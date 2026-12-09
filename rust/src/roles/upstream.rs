use super::storage::{Coordinates, StorageConfig};
use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use serde_bytes::ByteBuf;
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;

const UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Deserialize, Serialize)]
pub(super) struct LocationResponse {
    latitude: f64,
    longitude: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub location_id: Option<usize>,
    current: CurrentWeather,
    #[serde(skip_serializing_if = "Option::is_none")]
    current_units: Option<BTreeMap<String, Value>>,
}

impl LocationResponse {
    pub(super) fn interval_end(&self) -> i64 {
        self.current.interval_end
    }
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

#[derive(Deserialize, Serialize)]
pub(super) struct ForecastError {
    pub status: u32,
    pub content_type: String,
    pub body: ByteBuf,
}

impl ForecastError {
    fn text(status: u32, message: &str) -> Self {
        Self {
            status,
            content_type: "text/plain; charset=utf-8".into(),
            body: ByteBuf::from(message.as_bytes()),
        }
    }
}

pub(super) fn fetch_forecasts(
    coordinates: &[Coordinates],
    config: &StorageConfig,
) -> Result<Vec<LocationResponse>, ForecastError> {
    let body = fetch_upstream_forecast(coordinates, config)?;
    parse_forecasts(&body, &config.current, coordinates.len()).ok_or_else(|| {
        tarantool::say_warn!("Open-Meteo returned an invalid forecast response");
        ForecastError::text(502, "Invalid Open-Meteo forecast response")
    })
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
    let is_configured = |name: &str| configured_current.iter().any(|variable| variable == name);
    for (position, forecast) in location_responses.iter_mut().enumerate() {
        if forecast.location_id.unwrap_or(0) != position {
            return None;
        }
        // The ID belongs to this upstream batch. Cache each forecast independently.
        forecast.location_id = None;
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
    config: &StorageConfig,
) -> Result<Vec<u8>, ForecastError> {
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

    let client = fibreq::ClientBuilder::new()
        .pool_connect_timeout(UPSTREAM_CONNECT_TIMEOUT)
        .build();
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
        return Err(ForecastError {
            status: u32::from(u16::from(status)),
            content_type: "application/json; charset=utf-8".into(),
            body: ByteBuf::from(body),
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
        return Err(ForecastError::text(
            response_status,
            "Open-Meteo request failed",
        ));
    }

    upstream.bytes().map_err(upstream_error)
}

fn upstream_error(error: Box<fibreq::Error>) -> ForecastError {
    match error.as_ref() {
        fibreq::Error::URL(_) | fibreq::Error::UnsupportedSchema | fibreq::Error::EmptyHost => {
            tarantool::say_error!("Failed to build Open-Meteo request: {error}");
            ForecastError::text(500, "Internal server error")
        }
        fibreq::Error::Timeout => {
            tarantool::say_warn!("Open-Meteo request timed out: {error}");
            ForecastError::text(504, "Open-Meteo request timed out")
        }
        _ => {
            tarantool::say_warn!("Open-Meteo request failed: {error}");
            ForecastError::text(502, "Open-Meteo request failed")
        }
    }
}
