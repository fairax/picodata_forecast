use super::upstream::{self, ForecastError, LocationResponse};
use serde::de;
use serde::{Deserialize, Deserializer, Serialize};
use serde_bytes::ByteBuf;
use shors::transport::rpc::server::Server;
use shors::transport::{rpc, Context};
use std::cell::{OnceCell, RefCell};
use std::ffi::c_int;
use std::io;
use std::time::Duration;
use tarantool::clock;
use tarantool::error::{BoxError, TarantoolErrorCode};
use tarantool::index::IndexOptions;
use tarantool::space::{Field, Space};
use tarantool::tuple::{Encode, FunctionArgs, FunctionCtx, Tuple};
use url::Url;

const CACHE_SPACE: &str = "forecast_cache";
pub(super) const FORECAST_ROUTE: &str = "/forecast/shard";

const CACHE_TTL_SECONDS_DEFAULT: f64 = 600.0;
const MAX_CACHE_ENTRIES_PER_SHARD_DEFAULT: usize = 10_000;

const OPEN_METEO_FORECAST_URL_DEFAULT: &str = "https://api.open-meteo.com/v1/forecast";
const OPEN_METEO_TIMEOUT_DEFAULT: Duration = Duration::from_secs(10);
const OPEN_METEO_CURRENT_DEFAULT: &str = "temperature_2m";

#[derive(Clone, Deserialize)]
#[serde(default)]
pub(super) struct StorageConfig {
    #[serde(deserialize_with = "StorageConfig::deserialize_cache_ttl_seconds")]
    cache_ttl_seconds: f64,
    #[serde(deserialize_with = "StorageConfig::deserialize_max_cache_entries_per_shard")]
    max_cache_entries_per_shard: usize,
    #[serde(deserialize_with = "StorageConfig::deserialize_upstream_url")]
    pub(super) upstream_url: Url,
    #[serde(
        rename = "upstream_timeout_seconds",
        deserialize_with = "StorageConfig::deserialize_upstream_timeout"
    )]
    pub(super) upstream_timeout: Duration,
    #[serde(deserialize_with = "StorageConfig::deserialize_current")]
    pub(super) current: Vec<String>,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            cache_ttl_seconds: CACHE_TTL_SECONDS_DEFAULT,
            max_cache_entries_per_shard: MAX_CACHE_ENTRIES_PER_SHARD_DEFAULT,
            upstream_url: Self::default_upstream_url(),
            upstream_timeout: OPEN_METEO_TIMEOUT_DEFAULT,
            current: Self::default_current(),
        }
    }
}

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
pub struct Coordinates {
    pub latitude: f64,
    pub longitude: f64,
}

#[derive(Deserialize, Serialize)]
pub(super) struct ShardLocation {
    pub coordinates: Coordinates,
    pub bucket_id: i64,
    pub position: usize,
}

#[derive(Deserialize, Serialize)]
pub(super) struct ShardForecast {
    pub position: usize,
    pub response: LocationResponse,
}

#[derive(Deserialize, Serialize)]
pub(super) struct ShardForecasts {
    pub forecasts: Vec<ShardForecast>,
    pub cache_hit: bool,
}

thread_local! {
    static FORECAST_RPC_SERVER: OnceCell<Server> = const { OnceCell::new() };
    static STORAGE_CONFIG: RefCell<StorageConfig> = RefCell::new(StorageConfig::default());
}

#[tarantool::proc]
fn storage_validate_config(_config: Option<StorageConfig>) -> tarantool::Result<Tuple> {
    // Work around the pre-box.cfg() return-port crash by returning a Tuple.
    Tuple::new(&(true,))
}

#[tarantool::proc]
fn storage_apply_config(config: Option<StorageConfig>) -> tarantool::Result<bool> {
    STORAGE_CONFIG.with(|current| current.replace(config.unwrap_or_default()));
    tarantool::say_info!("Forecast storage configuration loaded");
    Ok(true)
}

fn init_forecast_rpc() -> Server {
    let server = Server::new();
    let forecast = rpc::route::Builder::new().with_path(FORECAST_ROUTE).build(
        |_: &mut Context, request: rpc::Request| -> tarantool::Result<_> {
            let locations: Vec<ShardLocation> = request.parse()?;
            Ok(fetch_shard_forecasts(&locations))
        },
    );
    server.register(Box::new(forecast));
    server
}

fn fetch_shard_forecasts(locations: &[ShardLocation]) -> Result<ShardForecasts, ForecastError> {
    let mut forecasts = Vec::with_capacity(locations.len());
    let mut misses = Vec::new();
    for location in locations {
        let cached = get_cache_entry(location.coordinates)
            .inspect_err(|error| tarantool::say_error!("Forecast cache read failed: {error}"));
        if let Ok(Some(forecast)) = cached {
            forecasts.push(ShardForecast {
                position: location.position,
                response: forecast,
            });
        } else {
            misses.push(location);
        }
    }

    let cache_hit = misses.is_empty();
    if !cache_hit {
        let coordinates: Vec<_> = misses.iter().map(|location| location.coordinates).collect();
        // The upstream call can yield while another fiber applies configuration.
        let config = STORAGE_CONFIG.with(|current| current.borrow().clone());
        let fetched = upstream::fetch_forecasts(&coordinates, &config)?;
        // Use the requested coordinates as cache keys. Open-Meteo reports grid-cell centers.
        for (location, forecast) in misses.into_iter().zip(fetched) {
            if let Err(error) = put_cache_entry(location.coordinates, location.bucket_id, &forecast)
            {
                tarantool::say_error!("Forecast cache write failed: {error}");
            }
            forecasts.push(ShardForecast {
                position: location.position,
                response: forecast,
            });
        }
    }

    Ok(ShardForecasts {
        forecasts,
        cache_hit,
    })
}

#[no_mangle]
pub extern "C" fn rpc_handler(ctx: FunctionCtx, args: FunctionArgs) -> c_int {
    FORECAST_RPC_SERVER.with(|server| server.get_or_init(init_forecast_rpc).handle(ctx, args))
}

#[tarantool::proc]
pub fn storage_init() -> tarantool::Result<bool> {
    tarantool::say_info!("Initializing forecast cache storage");
    create_schema()?;
    FORECAST_RPC_SERVER.with(|server| {
        server.get_or_init(init_forecast_rpc);
    });
    tarantool::say_info!("Forecast cache schema and RPC routes are ready");
    Ok(true)
}

fn create_schema() -> tarantool::Result<()> {
    let space = Space::builder(CACHE_SPACE)
        .if_not_exists(true)
        .format([
            Field::double("latitude"),
            Field::double("longitude"),
            Field::unsigned("bucket_id"),
            Field::varbinary("body"),
            Field::double("expires_at"),
            Field::double("last_access"),
        ])
        .create()?;

    space.create_index(
        "primary",
        &IndexOptions {
            if_not_exists: Some(true),
            parts: Some(vec!["latitude".into(), "longitude".into()]),
            ..Default::default()
        },
    )?;

    space.create_index(
        "bucket_id",
        &IndexOptions {
            unique: Some(false),
            if_not_exists: Some(true),
            parts: Some(vec!["bucket_id".into()]),
            ..Default::default()
        },
    )?;

    space.create_index(
        "expires_at",
        &IndexOptions {
            unique: Some(false),
            if_not_exists: Some(true),
            parts: Some(vec!["expires_at".into()]),
            ..Default::default()
        },
    )?;

    space.create_index(
        "lru",
        &IndexOptions {
            unique: Some(false),
            if_not_exists: Some(true),
            parts: Some(vec!["last_access".into()]),
            ..Default::default()
        },
    )?;

    Ok(())
}

// Field order matches the forecast_cache space format.
#[derive(Deserialize, Serialize)]
pub struct CacheRecord {
    pub latitude: f64,
    pub longitude: f64,
    pub bucket_id: i64,
    pub body: ByteBuf,
    pub expires_at: f64,
    pub last_access: f64,
}

impl Encode for CacheRecord {}

fn cache_space() -> tarantool::Result<Space> {
    Space::find(CACHE_SPACE).ok_or_else(|| {
        BoxError::new(
            TarantoolErrorCode::NoSuchSpace,
            format!("Space '{CACHE_SPACE}' does not exist"),
        )
        .into()
    })
}

fn get_cache_entry(coordinates: Coordinates) -> tarantool::Result<Option<LocationResponse>> {
    let now = clock::time();
    let space = cache_space()?;
    let key = (coordinates.latitude, coordinates.longitude);
    let Some(tuple) = space.get(&key)? else {
        return Ok(None);
    };
    let entry: CacheRecord = tuple.decode()?;
    if entry.expires_at <= now {
        space.delete(&key)?;
        return Ok(None);
    }
    let forecast = serde_json::from_slice(&entry.body).map_err(io::Error::from)?;
    // A hit refreshes the LRU position while the original expiration time still applies.
    space.update(&key, [("=", "last_access", now)])?;
    Ok(Some(forecast))
}

fn put_cache_entry(
    coordinates: Coordinates,
    bucket_id: i64,
    forecast: &LocationResponse,
) -> tarantool::Result<bool> {
    let (cache_ttl_seconds, max_cache_entries_per_shard) = STORAGE_CONFIG.with(|current| {
        let config = current.borrow();
        (config.cache_ttl_seconds, config.max_cache_entries_per_shard)
    });
    let now = clock::time();
    let expires_at = (now + cache_ttl_seconds).min(forecast.interval_end() as f64);
    if expires_at <= now {
        return Ok(false);
    }
    let body = serde_json::to_vec(forecast).map_err(io::Error::from)?;
    let space = cache_space()?;

    let count = space.len()?;
    let needs_eviction = count >= max_cache_entries_per_shard;

    if needs_eviction {
        // Reclaim an expired entry before evicting a forecast that can still be served.
        let candidate = match oldest_cache_entry(&space, "expires_at")? {
            Some(entry) if entry.expires_at <= now => Some(entry),
            _ => oldest_cache_entry(&space, "lru")?,
        };

        if let Some(candidate) = candidate {
            let candidate_key = (candidate.latitude, candidate.longitude);
            // The replacement itself refreshes the eviction candidate when the keys match.
            if candidate_key != (coordinates.latitude, coordinates.longitude) {
                space.delete(&candidate_key)?;
            }
        }
    }

    space.replace(&CacheRecord {
        latitude: coordinates.latitude,
        longitude: coordinates.longitude,
        bucket_id,
        body: ByteBuf::from(body),
        expires_at,
        last_access: now,
    })?;
    Ok(true)
}

fn oldest_cache_entry(space: &Space, index_name: &str) -> tarantool::Result<Option<CacheRecord>> {
    let index = space.index(index_name).ok_or_else(|| {
        BoxError::new(
            TarantoolErrorCode::NoSuchIndexName,
            format!("Cache index '{index_name}' does not exist"),
        )
    })?;
    // An empty key selects the minimum across the entire index without scanning the space.
    index.min(&())?.map(|tuple| tuple.decode()).transpose()
}

impl StorageConfig {
    fn deserialize_cache_ttl_seconds<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<f64, D::Error> {
        let seconds =
            Option::<f64>::deserialize(deserializer)?.unwrap_or(CACHE_TTL_SECONDS_DEFAULT);
        if !seconds.is_finite() || seconds <= 0.0 {
            return Err(de::Error::custom(
                "forecast_storage.cache_ttl_seconds must be a finite positive number",
            ));
        }
        Ok(seconds)
    }

    fn deserialize_max_cache_entries_per_shard<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<usize, D::Error> {
        let max_entries = Option::<usize>::deserialize(deserializer)?
            .unwrap_or(MAX_CACHE_ENTRIES_PER_SHARD_DEFAULT);
        if max_entries == 0 {
            return Err(de::Error::custom(
                "forecast_storage.max_cache_entries_per_shard must be a positive integer",
            ));
        }
        Ok(max_entries)
    }

    fn default_upstream_url() -> Url {
        Url::parse(OPEN_METEO_FORECAST_URL_DEFAULT).expect("valid default Open-Meteo URL")
    }

    fn default_current() -> Vec<String> {
        vec![OPEN_METEO_CURRENT_DEFAULT.to_owned()]
    }

    fn deserialize_upstream_url<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Url, D::Error> {
        let Some(upstream_url) = Option::<String>::deserialize(deserializer)? else {
            return Ok(Self::default_upstream_url());
        };
        Url::parse(&upstream_url)
            .ok()
            .filter(|url| {
                matches!(url.scheme(), "http" | "https") && url.has_host() && url.query().is_none()
            })
            .ok_or_else(|| {
                de::Error::custom(
                    "forecast_storage.upstream_url must be an HTTP(S) URL with a host and no query string",
                )
            })
    }

    fn deserialize_upstream_timeout<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Duration, D::Error> {
        match Option::<u64>::deserialize(deserializer)? {
            None => Ok(OPEN_METEO_TIMEOUT_DEFAULT),
            Some(seconds) if seconds > 0 => Ok(Duration::from_secs(seconds)),
            Some(_) => Err(de::Error::custom(
                "forecast_storage.upstream_timeout_seconds must be a positive integer",
            )),
        }
    }

    fn deserialize_current<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<String>, D::Error> {
        let Some(variables) = Option::<Vec<String>>::deserialize(deserializer)? else {
            return Ok(Self::default_current());
        };
        if variables.is_empty() {
            return Err(de::Error::custom(
                "forecast_storage.current must be a non-empty list of variable names",
            ));
        }
        if variables.iter().any(|variable| variable.contains(',')) {
            return Err(de::Error::custom(
                "forecast_storage.current must contain one variable name per entry, without commas",
            ));
        }
        Ok(variables)
    }
}
