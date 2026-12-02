use super::storage::{Coordinates, CACHE_GET_ROUTE, CACHE_PUT_ROUTE};
use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use serde_bytes::{ByteBuf, Bytes};
use serde_json::Value;
use shors::transport::http::{route::Builder, server::Server, Request, Response};
use shors::transport::rpc::client;
use shors::transport::Context;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::error::Error;
use std::time::Duration;
use tarantool::error::{BoxError, TarantoolErrorCode};
use tarantool::tlua::{AsLua, StaticLua};
use tarantool::tuple::Tuple;
use url::Url;

const OPEN_METEO_FORECAST_URL_DEFAULT: &str = "https://api.open-meteo.com/v1/forecast";
const OPEN_METEO_TIMEOUT_DEFAULT: Duration = Duration::from_secs(10);
const OPEN_METEO_CURRENT_DEFAULT: &str = "temperature_2m";

#[derive(Deserialize, Serialize)]
struct LocationResponse {
    latitude: f64,
    longitude: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    location_id: Option<usize>,
    current: CurrentWeather,
    #[serde(skip_serializing_if = "Option::is_none")]
    current_units: Option<BTreeMap<String, Value>>,
}

#[derive(Deserialize, Serialize)]
struct CurrentWeather {
    time: String,
    interval: u32,
    #[serde(skip)]
    interval_end: i64,
    #[serde(flatten)]
    variables: BTreeMap<String, Value>,
}

#[derive(Clone)]
struct ForecastConfig {
    upstream_url: Url,
    upstream_timeout: Duration,
    current: Vec<String>,
}

thread_local! {
    // Holding a config borrow across a yield can cause overlapping conflicting
    // borrows if another fiber applies configuration.
    static FORECAST_CONFIG: RefCell<ForecastConfig> = RefCell::new(ForecastConfig {
        upstream_url: Url::parse(OPEN_METEO_FORECAST_URL_DEFAULT).expect("valid default Open-Meteo URL"),
        upstream_timeout: OPEN_METEO_TIMEOUT_DEFAULT,
        current: vec![OPEN_METEO_CURRENT_DEFAULT.to_owned()],
    });
}

#[tarantool::proc]
fn router_validate_config(settings: Option<ForecastSettings>) -> tarantool::Result<Tuple> {
    settings.unwrap_or_default().resolve()?;
    // Work around the pre-box.cfg() return-port crash by returning a Tuple.
    Tuple::new(&(true,))
}

#[tarantool::proc]
fn router_apply_config(settings: Option<ForecastSettings>) -> tarantool::Result<bool> {
    let config = settings.unwrap_or_default().resolve()?;
    FORECAST_CONFIG.with(|current| current.replace(config));
    tarantool::say_info!("Forecast router configuration loaded");
    Ok(true)
}

#[tarantool::proc]
pub fn router_init() -> tarantool::Result<bool> {
    let lua = tarantool::lua_state();
    let lua_view = unsafe { StaticLua::from_static(lua.as_lua()) };
    shors::init_lua_functions(&lua_view)?;

    let route = Builder::new()
        .with_method("GET")
        .with_path("/forecast")
        .build(
            |_: &mut Context, request: Request| -> Result<Response, Box<dyn Error>> {
                let Some(coordinates) = parse_coordinates(&request.query) else {
                    return Ok(error_response(
                        400,
                        "Expected latitude and longitude lists with the same number of coordinates",
                    ));
                };
                Ok(fetch_forecasts(&coordinates))
            },
        );
    Server::new().register(Box::new(route));
    Ok(true)
}

fn parse_coordinates(query: &str) -> Option<Vec<Coordinates>> {
    let mut latitudes = None;
    let mut longitudes = None;
    // Only coordinates contribute to the cache key, so reject other parameters.
    for (name, value) in url::form_urlencoded::parse(query.as_bytes()) {
        let list = match name.as_ref() {
            "latitude" => &mut latitudes,
            "longitude" => &mut longitudes,
            _ => return None,
        };
        *list = Some(value);
    }
    let mut latitudes = latitudes.as_deref()?.split(',');
    let mut longitudes = longitudes.as_deref()?.split(',');
    let mut coordinates = Vec::new();
    // Pair by position and reject a request if either list runs out early.
    loop {
        let (latitude, longitude) = match (latitudes.next(), longitudes.next()) {
            (Some(latitude), Some(longitude)) => (latitude, longitude),
            (None, None) => return Some(coordinates),
            _ => return None,
        };
        let latitude = latitude.parse::<f64>().ok()?;
        let longitude = longitude.parse::<f64>().ok()?;
        // The cache lookup uses these values as index keys before upstream validation runs.
        if !latitude.is_finite() || !longitude.is_finite() {
            return None;
        }
        coordinates.push(Coordinates {
            latitude,
            longitude,
        });
    }
}

fn fetch_forecasts(coordinates: &[Coordinates]) -> Response {
    let bucket_ids: Vec<_> = coordinates
        .iter()
        .map(|point| location_bucket_id(&format!("{},{}", point.latitude, point.longitude)))
        .collect();
    if let Some(body) = read_cached_forecasts(coordinates, &bucket_ids) {
        return forecast_response(200, body, "HIT");
    }

    // On any miss, fetch the full batch with a shared set of location IDs.
    let config = FORECAST_CONFIG.with(|config| config.borrow().clone());
    let body = match fetch_upstream_forecast(coordinates, &config) {
        Ok(body) => body,
        Err(response) => return response,
    };

    let Some(forecasts) = parse_forecasts(&body, &config.current, coordinates.len()) else {
        tarantool::say_warn!("Open-Meteo returned an invalid forecast response");
        return error_response(502, "Invalid Open-Meteo forecast response");
    };

    let body = match forecasts.as_slice() {
        [forecast] => serde_json::to_vec(forecast),
        forecasts => serde_json::to_vec(forecasts),
    };
    let Ok(body) = body else {
        return error_response(500, "Internal server error");
    };
    cache_forecasts(coordinates, &bucket_ids, forecasts);
    forecast_response(200, body, "MISS")
}

fn parse_forecasts(
    body: &[u8],
    configured_current: &[String],
    location_count: usize,
) -> Option<Vec<LocationResponse>> {
    let mut location_responses: Vec<LocationResponse> =
        if body.iter().find(|byte| !byte.is_ascii_whitespace()) == Some(&b'[') {
            serde_json::from_slice(body).ok()?
        } else {
            vec![serde_json::from_slice(body).ok()?]
        };

    if location_responses.len() != location_count {
        return None;
    }
    // Open-Meteo may omit the ID for location zero.
    location_responses.sort_unstable_by_key(|forecast| forecast.location_id.unwrap_or(0));
    for (position, forecast) in location_responses.iter_mut().enumerate() {
        if forecast.location_id.unwrap_or(0) != position {
            return None;
        }
        if position == 0 {
            forecast.location_id = None;
        }
    }

    let is_configured = |name: &str| configured_current.iter().any(|variable| variable == name);
    for forecast in &mut location_responses {
        let current = &mut forecast.current;
        if current.interval == 0 {
            return None;
        }
        let time = NaiveDateTime::parse_from_str(&current.time, "%Y-%m-%dT%H:%M").ok()?;
        current.interval_end = time.and_utc().timestamp() + i64::from(current.interval);

        let variables = &mut current.variables;
        variables.retain(|name, _| is_configured(name));
        if !variables
            .values()
            .all(|value| value.is_number() || value.is_null())
        {
            return None;
        }
        if let Some(units) = &mut forecast.current_units {
            units.retain(|name, _| name == "time" || name == "interval" || is_configured(name));
            if !units.values().all(Value::is_string) {
                return None;
            }
        }
    }
    Some(location_responses)
}

fn fetch_upstream_forecast(
    coordinates: &[Coordinates],
    config: &ForecastConfig,
) -> Result<Vec<u8>, Response> {
    let mut url = config.upstream_url.clone();
    let timeout = config.upstream_timeout;
    let latitudes = coordinates
        .iter()
        .map(|point| point.latitude.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let longitudes = coordinates
        .iter()
        .map(|point| point.longitude.to_string())
        .collect::<Vec<_>>()
        .join(",");
    url.query_pairs_mut()
        .append_pair("latitude", &latitudes)
        .append_pair("longitude", &longitudes)
        .append_pair("current", &config.current.join(","))
        .append_pair("timezone", "GMT");

    let client = fibreq::ClientBuilder::new().build();
    let mut upstream = client
        .get(url.as_str())
        .map_err(upstream_error)?
        .tls_timeout(timeout)
        .request_timeout(timeout)
        .response_timeout(timeout)
        .send()
        .map_err(upstream_error)?;

    let status = upstream.status();
    if status.is_client_error() {
        let body = upstream.bytes().map_err(upstream_error)?;
        return Err(Response {
            status: u32::from(u16::from(status)),
            headers: [(
                "content-type".into(),
                "application/json; charset=utf-8".into(),
            )]
            .into(),
            body,
        });
    }
    if !status.is_success() {
        let status = u16::from(status);
        tarantool::say_warn!("Open-Meteo returned HTTP {status}");
        let response_status = if (500..600).contains(&status) {
            u32::from(status)
        } else {
            502
        };
        return Err(error_response(response_status, "Open-Meteo request failed"));
    }

    upstream.bytes().map_err(upstream_error)
}

fn upstream_error(error: Box<fibreq::Error>) -> Response {
    match error.as_ref() {
        fibreq::Error::URL(_) | fibreq::Error::UnsupportedSchema | fibreq::Error::EmptyHost => {
            tarantool::say_error!("Failed to build Open-Meteo request: {error}");
            error_response(500, "Internal server error")
        }
        fibreq::Error::Timeout => {
            tarantool::say_warn!("Open-Meteo request timed out: {error}");
            error_response(504, "Open-Meteo request timed out")
        }
        _ => {
            tarantool::say_warn!("Open-Meteo request failed: {error}");
            error_response(502, "Open-Meteo request failed")
        }
    }
}

fn read_cached_forecasts(
    coordinates: &[Coordinates],
    bucket_ids: &[Option<i64>],
) -> Option<Vec<u8>> {
    if let ([point], [bucket_id]) = (coordinates, bucket_ids) {
        return Some(read_cache((*bucket_id)?, *point)?.into_vec());
    }

    let mut response = vec![b'['];
    for (position, (&point, &bucket_id)) in coordinates.iter().zip(bucket_ids).enumerate() {
        let body = read_cache(bucket_id?, point)?;
        if position == 0 {
            // The first forecast omits location_id, matching Open-Meteo's JSON format.
            response.extend_from_slice(&body);
            continue;
        }

        // Cached objects have fields and omit location_id, so splice it in without decoding JSON.
        response.extend_from_slice(b",{\"location_id\":");
        response.extend_from_slice(position.to_string().as_bytes());
        response.push(b',');
        response.extend_from_slice(body.strip_prefix(b"{")?);
    }
    response.push(b']');
    Some(response)
}

fn cache_forecasts(
    coordinates: &[Coordinates],
    bucket_ids: &[Option<i64>],
    forecasts: Vec<LocationResponse>,
) {
    // Open-Meteo reports grid-cell centers in the body. Use request coordinates as cache keys.
    for ((&point, &bucket_id), mut forecast) in coordinates.iter().zip(bucket_ids).zip(forecasts) {
        if let Some(bucket_id) = bucket_id {
            // The location ID belongs to this batch, not the cached coordinate pair.
            forecast.location_id = None;
            if let Ok(body) = serde_json::to_vec(&forecast) {
                write_cache(bucket_id, point, &body, forecast.current.interval_end);
            }
        }
    }
}

fn location_bucket_id(key: &str) -> Option<i64> {
    tarantool::lua_state()
        .eval_with(
            "return require('vshard').router.bucket_id_strcrc32(...)",
            key,
        )
        .ok()
}

fn read_cache(bucket_id: i64, coordinates: Coordinates) -> Option<ByteBuf> {
    let lua = tarantool::lua_state();
    let response = client::Builder::new(&lua)
        .shard_endpoint(CACHE_GET_ROUTE)
        .call(&mut Context::background(), bucket_id, coordinates)
        .ok()?;
    response.decode::<(Option<ByteBuf>,)>().ok()?.0
}

fn write_cache(bucket_id: i64, coordinates: Coordinates, body: &[u8], interval_end: i64) {
    let lua = tarantool::lua_state();
    let _ = client::Builder::new(&lua)
        .shard_endpoint(CACHE_PUT_ROUTE)
        .call(
            &mut Context::background(),
            bucket_id,
            (coordinates, bucket_id, Bytes::new(body), interval_end),
        );
}

fn forecast_response(status: u32, body: Vec<u8>, cache_status: &str) -> Response {
    Response {
        status,
        headers: [
            ("content-type".into(), "application/json".into()),
            ("x-cache".into(), cache_status.into()),
        ]
        .into(),
        body,
    }
}

fn error_response(status: u32, message: &str) -> Response {
    Response {
        status,
        headers: [("content-type".into(), "text/plain; charset=utf-8".into())].into(),
        body: message.as_bytes().to_vec(),
    }
}

#[derive(Default, serde::Deserialize)]
#[serde(default)]
struct ForecastSettings {
    upstream_url: Option<String>,
    upstream_timeout_seconds: Option<u64>,
    current: Option<Vec<String>>,
}

impl ForecastSettings {
    fn resolve(self) -> tarantool::Result<ForecastConfig> {
        Ok(ForecastConfig {
            upstream_url: Self::parse_upstream_url(self.upstream_url.as_deref())?,
            upstream_timeout: Self::parse_upstream_timeout(self.upstream_timeout_seconds)?,
            current: Self::parse_current(self.current)?,
        })
    }

    fn parse_upstream_url(upstream_url: Option<&str>) -> tarantool::Result<Url> {
        Url::parse(upstream_url.unwrap_or(OPEN_METEO_FORECAST_URL_DEFAULT))
            .ok()
            .filter(|url| {
                matches!(url.scheme(), "http" | "https") && url.has_host() && url.query().is_none()
            })
            .ok_or_else(|| {
                BoxError::new(
                    TarantoolErrorCode::IllegalParams,
                    "forecast_router.upstream_url must be an HTTP(S) URL with a host and no query string",
                )
                .into()
            })
    }

    fn parse_upstream_timeout(timeout_seconds: Option<u64>) -> tarantool::Result<Duration> {
        match timeout_seconds {
            None => Ok(OPEN_METEO_TIMEOUT_DEFAULT),
            Some(seconds) if seconds > 0 => Ok(Duration::from_secs(seconds)),
            Some(_) => Err(BoxError::new(
                TarantoolErrorCode::IllegalParams,
                "forecast_router.upstream_timeout_seconds must be a positive integer",
            )
            .into()),
        }
    }

    fn parse_current(current: Option<Vec<String>>) -> tarantool::Result<Vec<String>> {
        let Some(variables) = current else {
            return Ok(vec![OPEN_METEO_CURRENT_DEFAULT.to_owned()]);
        };
        if variables.is_empty() {
            return Err(BoxError::new(
                TarantoolErrorCode::IllegalParams,
                "forecast_router.current must be a non-empty list of variable names",
            )
            .into());
        }
        if variables.iter().any(|variable| variable.contains(',')) {
            return Err(BoxError::new(
                TarantoolErrorCode::IllegalParams,
                "forecast_router.current must contain one variable name per entry, without commas",
            )
            .into());
        }
        Ok(variables)
    }
}
