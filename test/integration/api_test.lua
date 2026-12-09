local t = require('luatest')
local g = t.group('integration_api')

local helper = require('test.helper')
local clock = require('clock')
local http_server = require('http.server')
local json = require('json')

local CURRENT_VARIABLES = {'temperature_2m', 'relative_humidity_2m', 'weather_code'}
local FORECAST_TIMESTAMP = math.floor(clock.time() / 60) * 60
local FORECAST_TIME = os.date('!%Y-%m-%dT%H:%M', FORECAST_TIMESTAMP)

local function forecast_for(latitude, longitude)
    return {
        latitude = latitude,
        longitude = longitude,
        current_units = {
            time = 'iso8601', interval = 'seconds',
            temperature_2m = '°C', relative_humidity_2m = '%', weather_code = 'wmo code',
        },
        current = {
            time = FORECAST_TIME,
            interval = 900,
            temperature_2m = latitude,
            relative_humidity_2m = 50,
            weather_code = json.NULL,
        },
    }
end

local function upstream_forecast_for(latitude, longitude)
    local forecast = forecast_for(latitude, longitude)
    forecast.timezone = 'GMT'
    forecast.current.unrequested = {unexpected = true}
    forecast.current_units.unrequested = 'unit'
    return forecast
end

local function start_upstream(cg)
    local upstream = http_server.new('127.0.0.1', 0)
    upstream:route({method = 'GET', path = '/v1/forecast'}, function(req)
        local scenario = cg.upstream_scenario
        if scenario == 'unavailable'
            or (scenario == 'partially_unavailable' and req:query_param().latitude == '90') then
            return {status = 503, body = 'Mock upstream unavailable'}
        elseif scenario == 'invalid_coordinates' then
            local response = req:render({json = {error = true, reason = 'Latitude out of range'}})
            response.status = 400
            return response
        end

        local query = req:query_param()
        if scenario == 'batch_misses'
            and not ((query.latitude == '6,7' and query.longitude == '10,10')
                or (query.latitude == '3' and query.longitude == '30')) then
            return {status = 400, body = '{"error":true,"reason":"Unexpected forecast batch"}'}
        end
        local latitudes = query.latitude:split(',')
        local longitudes = query.longitude:split(',')
        local forecasts = {}
        for i, latitude in ipairs(latitudes) do
            local forecast = upstream_forecast_for(tonumber(latitude), tonumber(longitudes[i]))
            if i > 1 then
                forecast.location_id = i - 1
            end
            table.insert(forecasts, 1, forecast)
        end
        if scenario == 'short_interval' then
            forecasts[1].current.interval = cg.short_interval_end - FORECAST_TIMESTAMP
        elseif scenario == 'incomplete_forecast' then
            return req:render({json = {latitude = forecasts[1].latitude, timezone = 'GMT'}})
        elseif scenario == 'incomplete_batch' then
            return req:render({json = {forecasts[#forecasts]}})
        elseif scenario == 'duplicate_location_id' then
            forecasts[1].location_id = 0
        elseif scenario == 'out_of_range_location_id' then
            forecasts[1].location_id = #forecasts
        end
        return req:render({json = #forecasts == 1 and forecasts[1] or forecasts})
    end)
    upstream:start()
    return upstream
end

g.before_all(function(cg)
    cg.upstream = start_upstream(cg)
    local upstream_url = ('http://127.0.0.1:%s/v1/forecast'):format(cg.upstream.tcp_server:name().port)
    cg.cluster = helper.cluster
    cg.cluster:start()
    local response = cg.cluster:upload_config({
        forecast_router = {rpc_timeout_seconds = 35},
        forecast_storage = {upstream_url = upstream_url, current = CURRENT_VARIABLES},
    })
    t.assert_equals(response.status, 200)
end)

local function clear_forecast_cache(cluster)
    for _, storage in ipairs(cluster:servers_by_role('app.roles.storage')) do
        storage.net_box:eval([[
            if box.info.ro then
                return
            end
            box.space.forecast_cache:truncate()
        ]])
    end
end

g.before_each(function(cg)
    clear_forecast_cache(cg.cluster)
    cg.upstream_scenario = nil
    cg.short_interval_end = nil
end)

g.after_all(function(cg)
    if cg.upstream ~= nil then
        cg.upstream:stop()
        cg.upstream = nil
    end
    if cg.cluster ~= nil then
        helper.stop_cluster(cg.cluster)
    end
end)

local function location(latitude, longitude)
    return {latitude = latitude, longitude = longitude}
end

local function forecast_request(cg, locations, expected_cache_status)
    local response = cg.cluster.main_server:http_request('post', '/forecast', {json = locations})
    t.assert_equals(response.status, 200)
    t.assert_equals(response.headers['content-type'], 'application/json')
    t.assert_equals(response.headers['x-cache'], expected_cache_status)
    return json.decode(response.body)
end

local function bucket_ids_for_keys(cluster, keys)
    return cluster.main_server:exec(function(keys)
        local router = require('vshard').router
        local bucket_ids = {}
        for i, key in ipairs(keys) do
            bucket_ids[i] = router.bucket_id_strcrc32(('%s,%s'):format(key[1], key[2]))
        end
        return bucket_ids
    end, {keys})
end

g.test_metrics = function(cg)
    local server = cg.cluster.main_server
    local response = server:http_request('get', '/metrics')
    t.assert_equals(response.status, 200)
    t.assert_equals(response.reason, "Ok")
end

do
    local seeded_forecast = forecast_for(5, 10)
    -- The upstream mock uses latitude as the temperature, so use a distinct cached value.
    seeded_forecast.current.temperature_2m = 42

    g.before_test('test_forecast_reads_seeded_cache_entry', function(cg)
        local key = {seeded_forecast.latitude, seeded_forecast.longitude}
        local bucket_id = bucket_ids_for_keys(cg.cluster, {key})[1]
        local storage = cg.cluster:server('storage-a-1').net_box
        storage:eval([[
            local key, bucket_id, body = ...
            local now = require('clock').time()
            -- Encode the JSON as MessagePack bin16 for the varbinary body field.
            local header = string.char(0xc5, math.floor(#body / 256), #body % 256)
            local binary = require('msgpack').object_from_raw(header .. body)
            box.space.forecast_cache:replace({key[1], key[2], bucket_id, binary, now + 60, now})
        ]], {key, bucket_id, json.encode(seeded_forecast)})
    end)

    g.test_forecast_reads_seeded_cache_entry = function(cg)
        local point = location(seeded_forecast.latitude, seeded_forecast.longitude)
        t.assert_equals(forecast_request(cg, {point}, 'HIT'), {seeded_forecast})
    end
end

g.test_forecast_caches_single_location = function(cg)
    local point = location(1, 10)
    point.current = 'temperature_2m'
    local expected = {forecast_for(1, 10)}

    t.assert_equals(forecast_request(cg, {point}, 'MISS'), expected)
    t.assert_equals(forecast_request(cg, {{1, 10}}, 'HIT'), expected)
end

g.test_forecast_writes_to_owning_shard = function(cg)
    local owner = cg.cluster:server('storage-b-1').net_box
    local non_owner = cg.cluster:server('storage-a-1').net_box
    local key = {16, 10}
    local point = location(unpack(key))
    local expected = {forecast_for(key[1], key[2])}

    t.assert_equals(forecast_request(cg, {point}, 'MISS'), expected)
    t.assert_equals(owner.space.forecast_cache.index.primary:count(), 1)
    t.assert_equals(non_owner.space.forecast_cache.index.primary:count(), 0)
    t.assert(owner.space.forecast_cache:get(key))
end

g.test_forecast_caches_batch_in_request_order = function(cg)
    local cached = forecast_for(4, 20)
    t.assert_equals(forecast_request(cg, {location(4, 20)}, 'MISS'), {cached})

    local expected = {forecast_for(6, 10), forecast_for(3, 30), forecast_for(7, 10), cached}
    for i = 2, #expected do
        expected[i].location_id = i - 1
    end
    local points = {location(6, 10), location(3, 30), location(7, 10), location(4, 20)}
    cg.upstream_scenario = 'batch_misses'
    t.assert_equals(forecast_request(cg, points, 'MISS'), expected)
    cg.upstream_scenario = 'unavailable'
    t.assert_equals(forecast_request(cg, points, 'HIT'), expected)
    t.assert_equals(forecast_request(cg, {location(3, 30)}, 'HIT'), {forecast_for(3, 30)})
end

do
    local original_config

    g.before_test('test_forecast_evicts_when_cache_is_full', function(cg)
        original_config = cg.cluster:download_config()
        local config = table.copy(original_config)
        config.forecast_storage = table.copy(original_config.forecast_storage)
        config.forecast_storage.max_cache_entries_per_shard = 1
        t.assert_equals(cg.cluster:upload_config(config).status, 200)
    end)

    g.after_test('test_forecast_evicts_when_cache_is_full', function(cg)
        if original_config ~= nil then
            t.assert_equals(cg.cluster:upload_config(original_config).status, 200)
            original_config = nil
        end
    end)

    g.test_forecast_evicts_when_cache_is_full = function(cg)
        local storage = cg.cluster:server('storage-a-1').net_box
        local first, second = {14, 10}, {15, 10}
        t.assert_equals(bucket_ids_for_keys(cg.cluster, {first, second}), {2, 2})
        local space = storage.space.forecast_cache

        t.assert_equals(forecast_request(cg, {location(unpack(first))}, 'MISS'), {forecast_for(unpack(first))})
        t.assert(space:get(first))
        t.assert_equals(forecast_request(cg, {location(unpack(second))}, 'MISS'), {forecast_for(unpack(second))})

        t.assert_equals(space:get(first), nil)
        t.assert(space:get(second))
    end
end

g.test_forecast_cache_expires_at_interval_end = function(cg)
    local point = location(82, 10)
    local short_interval_end = math.ceil(clock.time()) + 60
    cg.upstream_scenario = 'short_interval'
    cg.short_interval_end = short_interval_end
    local forecasts = forecast_request(cg, {point}, 'MISS')
    local key = {82, 10}
    local storage = cg.cluster:server('storage-b-1').net_box
    local space = storage.space.forecast_cache
    local entry = assert(space:get(key))
    t.assert_equals(entry.expires_at, short_interval_end)
    -- Before the first hit, last_access is the insertion time.
    local inserted_at = entry.last_access
    t.assert_equals(forecast_request(cg, {point}, 'HIT'), forecasts)
    t.assert(space:update(key, {{'=', 'expires_at', inserted_at}}))
    t.assert_equals(forecast_request(cg, {point}, 'MISS'), forecasts)
    t.assert_equals(forecast_request(cg, {point}, 'HIT'), forecasts)
end

g.test_forecast_rejects_comma_separated_current_config_entries = function(cg)
    local response = cg.cluster:upload_config({
        forecast_storage = {current = {'temperature_2m,weather_code'}},
    }, {raise = false})

    t.assert_str_contains(response.body, 'one variable name per entry, without commas')
end

g.test_forecast_rejects_invalid_request_bodies = function(cg)
    local server = cg.cluster.main_server
    for _, body in ipairs({
        '',
        '[{"latitude":1,',
        '{"latitude":1,"longitude":10}',
        '[{"latitude":1}]',
        '[{"latitude":"1","longitude":10}]',
        '[{"latitude":1e500,"longitude":10}]',
        '[]',
        '[1,10]',
        '[[1,10,20]]',
        '[{"latitude":1,"longitude":10},{"latitude":2}]',
    }) do
        local response = server:http_request('post', '/forecast', {
            body = body,
            http = {headers = {['Content-Type'] = 'application/json'}},
            raise = false,
        })
        t.assert_equals(response.status, 400, body)
        t.assert_equals(response.headers['x-cache'], nil, body)
    end
end

g.test_forecast_rejects_invalid_upstream_responses = function(cg)
    local server = cg.cluster.main_server
    local batch = {location(88, 10), location(87, 10)}
    for _, scenario in ipairs({
        'incomplete_forecast',
        'incomplete_batch',
        'duplicate_location_id',
        'out_of_range_location_id',
    }) do
        cg.upstream_scenario = scenario
        local points = scenario == 'incomplete_forecast' and {location(89, 10)} or batch
        for _ = 1, 2 do
            local response = server:http_request('post', '/forecast', {json = points, raise = false})
            t.assert_equals(response.status, 502)
            t.assert_equals(response.body, 'Invalid Open-Meteo forecast response')
            t.assert_equals(response.headers['x-cache'], nil)
        end
    end
    cg.upstream_scenario = nil
    t.assert_equals(forecast_request(cg, {location(88, 10)}, 'MISS'), {forecast_for(88, 10)})
end

g.test_forecast_returns_upstream_client_error = function(cg)
    cg.upstream_scenario = 'invalid_coordinates'
    local response = cg.cluster.main_server:http_request(
        'post', '/forecast', {json = {location(91, 10)}, raise = false}
    )
    t.assert_equals(response.status, 400)
    t.assert_equals(response.headers['content-type'], 'application/json; charset=utf-8')
    t.assert_equals(json.decode(response.body), {error = true, reason = 'Latitude out of range'})
    t.assert_equals(response.headers['x-cache'], nil)
end

g.test_forecast_does_not_cache_upstream_client_error = function(cg)
    cg.upstream_scenario = 'invalid_coordinates'
    local response = cg.cluster.main_server:http_request(
        'post', '/forecast', {json = {location(91, 10)}, raise = false}
    )
    t.assert_equals(response.status, 400)

    local storage_a = cg.cluster:server('storage-a-1').net_box
    local storage_b = cg.cluster:server('storage-b-1').net_box
    t.assert_equals(storage_a.space.forecast_cache.index.primary:count(), 0, 'storage-a-1')
    t.assert_equals(storage_b.space.forecast_cache.index.primary:count(), 0, 'storage-b-1')
end

g.test_forecast_reports_upstream_failure = function(cg)
    cg.upstream_scenario = 'partially_unavailable'
    local response = cg.cluster.main_server:http_request(
        'post', '/forecast', {json = {location(6, 10), location(90, 10)}, raise = false}
    )
    t.assert_equals(response.status, 503)
    t.assert_equals(response.body, 'Open-Meteo request failed')
    t.assert_equals(response.headers['x-cache'], nil)
    t.assert_equals(forecast_request(cg, {location(6, 10)}, 'HIT'), {forecast_for(6, 10)})
    t.assert_equals(cg.cluster:server('storage-a-1').net_box.space.forecast_cache.index.primary:count(), 0)
end
