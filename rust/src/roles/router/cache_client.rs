use super::super::storage::{Coordinates, ShardForecasts, ShardLocation, FORECAST_ROUTE};
use super::super::upstream::{ForecastError, LocationResponse};
use shors::transport::rpc::client;
use shors::transport::Context;
use std::collections::HashMap;
use std::time::Duration;
use tarantool::tlua;

pub(super) enum FetchError {
    Storage,
    Forecast(ForecastError),
}

/// Fetches forecasts from their owning shards and returns them in input order.
///
/// Applies the timeout to each shard call. The returned flag is true only if
/// every forecast came from the cache.
///
/// # Errors
///
/// Returns [`FetchError::Storage`] if routing or an RPC fails or a reply is
/// invalid. Returns [`FetchError::Forecast`] if a shard reports a forecast error.
pub(super) fn fetch_forecasts(
    coordinates: &[Coordinates],
    timeout: Duration,
) -> Result<(Vec<LocationResponse>, bool), FetchError> {
    let groups = group_by_shard(coordinates).ok_or(FetchError::Storage)?;
    let lua = tarantool::lua_state();
    let endpoint = client::Builder::new(&lua)
        .shard_endpoint(FORECAST_ROUTE)
        .with_timeout(timeout);
    let mut forecasts = Vec::new();
    forecasts.resize_with(coordinates.len(), || None);
    let mut cache_hit = true;
    for group in groups {
        let expected_count = group.len();
        let result = endpoint
            .call(&mut Context::background(), group[0].bucket_id, group)
            .map_err(|error| error.to_string())
            .and_then(|tuple| {
                tuple
                    .decode::<(Result<ShardForecasts, ForecastError>,)>()
                    .map_err(|error| error.to_string())
            });
        let reply = match result {
            Ok((Ok(reply),)) if reply.forecasts.len() == expected_count => reply,
            Ok((Err(error),)) => return Err(FetchError::Forecast(error)),
            Ok((Ok(reply),)) => {
                tarantool::say_warn!(
                    "Forecast storage returned {} forecasts (expected {expected_count})",
                    reply.forecasts.len()
                );
                return Err(FetchError::Storage);
            }
            Err(error) => {
                tarantool::say_warn!("Forecast storage RPC failed: {error}");
                return Err(FetchError::Storage);
            }
        };
        cache_hit &= reply.cache_hit;
        for forecast in reply.forecasts {
            let Some(slot) = forecasts.get_mut(forecast.position) else {
                return Err(FetchError::Storage);
            };
            if slot.replace(forecast.response).is_some() {
                return Err(FetchError::Storage);
            }
        }
    }

    let forecasts = forecasts
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or(FetchError::Storage)?;
    Ok((forecasts, cache_hit))
}

#[derive(tlua::LuaRead)]
struct ShardRoute {
    bucket_id: i64,
    uuid: String,
}

/// Pairs each coordinate with its bucket ID and owning replicaset UUID in input order.
///
/// Resolves each distinct bucket once in a single Lua call. Logs lookup errors and returns `None`.
fn resolve_shard_routes(coordinates: &[Coordinates]) -> Option<Vec<(Coordinates, ShardRoute)>> {
    let keys: Vec<_> = coordinates
        .iter()
        .map(|point| format!("{},{}", point.latitude, point.longitude))
        .collect();
    // Q: Could we use `router.route` directly in Rust instead of calling Lua?
    let routes: Vec<ShardRoute> = tarantool::lua_state()
        .eval_with(
            "local keys = ...
             local router = require('vshard').router
             local owners = {}
             local routes = {}
             for i, key in ipairs(keys) do
                 local bucket_id = router.bucket_id_strcrc32(key)
                 local uuid = owners[bucket_id]
                 if uuid == nil then
                     local replicaset, err = router.route(bucket_id)
                     if not replicaset then error(err) end
                     uuid = replicaset.uuid
                     owners[bucket_id] = uuid
                 end
                 routes[i] = {bucket_id = bucket_id, uuid = uuid}
             end
             return routes",
            keys,
        )
        .inspect_err(|error| tarantool::say_warn!("Failed to resolve forecast shards: {error}"))
        .ok()?;
    Some(coordinates.iter().copied().zip(routes).collect())
}

fn group_by_shard(coordinates: &[Coordinates]) -> Option<Vec<Vec<ShardLocation>>> {
    let routes = resolve_shard_routes(coordinates)?;
    let mut group_indices = HashMap::new();
    let mut groups = Vec::new();
    for (position, (point, ShardRoute { bucket_id, uuid })) in routes.into_iter().enumerate() {
        let index = *group_indices.entry(uuid).or_insert_with(|| {
            groups.push(Vec::new());
            groups.len() - 1
        });
        groups[index].push(ShardLocation {
            coordinates: point,
            bucket_id,
            position,
        });
    }
    Some(groups)
}
