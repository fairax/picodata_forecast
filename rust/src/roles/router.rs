mod cache_client;

use super::storage::Coordinates;
use super::upstream::LocationResponse;
use serde::{de, Deserialize, Deserializer};
use shors::transport::http::{route::Builder, server::Server, Request as HttpRequest, Response};
use shors::transport::Context;
use std::cell::Cell;
use std::error::Error;
use std::time::Duration;
use tarantool::tlua::{AsLua, StaticLua};
use tarantool::tuple::Tuple;

const RPC_TIMEOUT_DEFAULT: Duration = Duration::from_secs(35);

#[derive(Deserialize)]
#[serde(transparent)]
struct Request {
    coordinates: Vec<Coordinates>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(default)]
struct RouterConfig {
    #[serde(
        rename = "rpc_timeout_seconds",
        deserialize_with = "RouterConfig::deserialize_rpc_timeout"
    )]
    rpc_timeout: Duration,
}

impl Default for RouterConfig {
    fn default() -> Self {
        Self {
            rpc_timeout: RPC_TIMEOUT_DEFAULT,
        }
    }
}

impl RouterConfig {
    fn deserialize_rpc_timeout<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Duration, D::Error> {
        match Option::<u64>::deserialize(deserializer)? {
            None => Ok(RPC_TIMEOUT_DEFAULT),
            Some(seconds) if seconds > 0 => Ok(Duration::from_secs(seconds)),
            Some(_) => Err(de::Error::custom(
                "forecast_router.rpc_timeout_seconds must be a positive integer",
            )),
        }
    }
}

thread_local! {
    static ROUTER_CONFIG: Cell<RouterConfig> = Cell::new(RouterConfig::default());
}

#[tarantool::proc]
fn router_validate_config(_config: Option<RouterConfig>) -> tarantool::Result<Tuple> {
    // Work around the pre-box.cfg() return-port crash by returning a Tuple.
    Tuple::new(&(true,))
}

#[tarantool::proc]
fn router_apply_config(config: Option<RouterConfig>) -> tarantool::Result<bool> {
    ROUTER_CONFIG.set(config.unwrap_or_default());
    tarantool::say_info!("Forecast router configuration loaded");
    Ok(true)
}

#[tarantool::proc]
pub fn router_init() -> tarantool::Result<bool> {
    let lua = tarantool::lua_state();
    let lua_view = unsafe { StaticLua::from_static(lua.as_lua()) };
    shors::init_lua_functions(&lua_view)?;

    let route = Builder::new()
        .with_method("POST")
        .with_path("/forecast")
        .build(
            |_: &mut Context, request: HttpRequest| -> Result<Response, Box<dyn Error>> {
                match request.parse::<Request>() {
                    Ok(request) if !request.coordinates.is_empty() => {
                        Ok(fetch_forecasts(&request.coordinates))
                    }
                    _ => Ok(error_response(
                        400,
                        "Expected a non-empty JSON array of locations with numeric latitude and longitude",
                    )),
                }
            },
        );
    Server::new().register(Box::new(route));
    Ok(true)
}

fn fetch_forecasts(coordinates: &[Coordinates]) -> Response {
    let (forecasts, cache_hit) =
        match cache_client::fetch_forecasts(coordinates, ROUTER_CONFIG.get().rpc_timeout) {
            Ok(reply) => reply,
            Err(cache_client::FetchError::Forecast(error)) => {
                return Response {
                    status: error.status,
                    headers: [("content-type".into(), error.content_type.into())].into(),
                    body: error.body.into_vec(),
                };
            }
            Err(cache_client::FetchError::Storage) => return storage_error_response(),
        };
    forecast_response(forecasts, cache_hit)
}

fn storage_error_response() -> Response {
    error_response(502, "Forecast storage request failed")
}

fn forecast_response(mut forecasts: Vec<LocationResponse>, cache_hit: bool) -> Response {
    for (position, forecast) in forecasts.iter_mut().enumerate() {
        forecast.location_id = (position != 0).then_some(position);
    }

    let body = match serde_json::to_vec(&forecasts) {
        Ok(body) => body,
        Err(error) => {
            tarantool::say_error!("Failed to serialize forecasts: {error}");
            return error_response(500, "Internal server error");
        }
    };
    let cache_status = if cache_hit { "HIT" } else { "MISS" };
    Response {
        status: 200,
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
