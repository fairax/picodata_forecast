local t = require('luatest')
local g = t.group('integration_api')

local helper = require('test.helper')
local clock = require('clock')
local fiber = require('fiber')
local http_server = require('http.server')
local json = require('json')

local CURRENT_VARIABLES = {'temperature_2m', 'relative_humidity_2m', 'weather_code'}
local INCOMPLETE_FORECAST = {latitude = 89, timezone = 'GMT'}
local FORECAST_TIMESTAMP = math.floor(clock.time() / 60) * 60
local FORECAST_TIME = os.date('!%Y-%m-%dT%H:%M', FORECAST_TIMESTAMP)
local short_interval_end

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
    if latitude == 82 then
        forecast.current.interval = short_interval_end - FORECAST_TIMESTAMP
    end
    return forecast
end

local function start_upstream()
    local upstream = http_server.new('127.0.0.1', 0)
    upstream:route({method = 'GET', path = '/v1/forecast'}, function(req)
        local query = req:query_param()
        if query.latitude == '91' then
            return {status = 422, body = 'Upstream error details'}
        end
        if query.latitude == '88,87' then
            return req:render({json = {upstream_forecast_for(88, 10)}})
        end
        if query.latitude == '90' then
            return {status = 503, body = 'Mock upstream unavailable'}
        end
        if query.latitude == tostring(INCOMPLETE_FORECAST.latitude) then
            return req:render({json = INCOMPLETE_FORECAST})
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
        if query.latitude == '86,85' then
            forecasts[1].location_id = 0
        elseif query.latitude == '84,83' then
            forecasts[1].location_id = 2
        end
        return req:render({json = #forecasts == 1 and forecasts[1] or forecasts})
    end)
    upstream:start()
    return upstream
end

g.before_all(function(cg)
    cg.upstream = start_upstream()
    local upstream_url = ('http://127.0.0.1:%s/v1/forecast'):format(cg.upstream.tcp_server:name().port)
    cg.cluster = helper.cluster
    cg.cluster:start()
    local response = cg.cluster:upload_config({
        forecast_router = {upstream_url = upstream_url, current = CURRENT_VARIABLES},
    })
    t.assert_equals(response.status, 200)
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

local function forecast_request(cg, query, expected_cache_status)
    local response = cg.cluster.main_server:http_request('get', '/forecast?' .. query)
    t.assert_equals(response.status, 200)
    t.assert_equals(response.headers['x-cache'], expected_cache_status)
    return json.decode(response.body)
end

g.test_metrics = function(cg)
    local server = cg.cluster.main_server
    local response = server:http_request('get', '/metrics')
    t.assert_equals(response.status, 200)
    t.assert_equals(response.reason, "Ok")
end

g.test_forecast_caches_single_location = function(cg)
    local query = 'latitude=1&longitude=10'
    local expected = forecast_for(1, 10)

    t.assert_equals(forecast_request(cg, query, 'MISS'), expected)
    t.assert_equals(forecast_request(cg, query, 'HIT'), expected)
end

g.test_forecast_caches_batch_in_request_order = function(cg)
    local first = forecast_for(4, 20)
    local second = forecast_for(3, 30)
    second.location_id = 1
    local expected = {first, second}
    local query = 'latitude=4,3&longitude=20,30'

    t.assert_equals(forecast_request(cg, 'latitude=4&longitude=20', 'MISS'), first)
    t.assert_equals(forecast_request(cg, query, 'MISS'), expected)
    t.assert_equals(forecast_request(cg, query, 'HIT'), expected)
    t.assert_equals(forecast_request(cg, 'latitude=3&longitude=30', 'HIT'), forecast_for(3, 30))
end

g.test_forecast_cache_expires_at_interval_end = function(cg)
    local query = 'latitude=82&longitude=10'
    short_interval_end = math.ceil(clock.time()) + 3
    local forecast = forecast_request(cg, query, 'MISS')
    t.assert_equals(forecast_request(cg, query, 'HIT'), forecast)
    fiber.sleep(math.max(0, short_interval_end - clock.time()) + 0.05)
    t.assert_equals(forecast_request(cg, query, 'MISS'), forecast)
end

g.test_forecast_rejects_comma_separated_current_config_entries = function(cg)
    local response = cg.cluster:upload_config({
        forecast_router = {current = {'temperature_2m,weather_code'}},
    }, {raise = false})

    t.assert_str_contains(response.body, 'one variable name per entry, without commas')
end

g.test_forecast_rejects_invalid_queries = function(cg)
    local server = cg.cluster.main_server
    for _, query in ipairs({
        'latitude=1',
        'latitude=1,2&longitude=10',
        'latitude=invalid&longitude=10',
        'latitude=1&longitude=10&current=temperature_2m',
    }) do
        local response = server:http_request('get', '/forecast?' .. query, {raise = false})
        t.assert_equals(response.status, 400, query)
        t.assert_equals(response.headers['x-cache'], nil, query)
    end
end

g.test_forecast_rejects_invalid_upstream_responses = function(cg)
    local server = cg.cluster.main_server
    for _, query in ipairs({
        'latitude=89&longitude=10',
        'latitude=88,87&longitude=10,10',
        'latitude=86,85&longitude=10,10',
        'latitude=84,83&longitude=10,10',
    }) do
        for _ = 1, 2 do
            local response = server:http_request('get', '/forecast?' .. query, {raise = false})
            t.assert_equals(response.status, 502)
            t.assert_equals(response.body, 'Invalid Open-Meteo forecast response')
            t.assert_equals(response.headers['x-cache'], nil)
        end
    end
    t.assert_equals(forecast_request(cg, 'latitude=88&longitude=10', 'MISS'), forecast_for(88, 10))
end

g.test_forecast_hides_upstream_client_error_body = function(cg)
    local response = cg.cluster.main_server:http_request(
        'get', '/forecast?latitude=91&longitude=10', {raise = false}
    )
    t.assert_equals(response.status, 422)
    t.assert_equals(response.body, 'Open-Meteo request failed')
    t.assert_equals(response.headers['x-cache'], nil)
end

g.test_forecast_reports_upstream_failure = function(cg)
    local response = cg.cluster.main_server:http_request(
        'get', '/forecast?latitude=90&longitude=10', {raise = false}
    )
    t.assert_equals(response.status, 503)
    t.assert_equals(response.body, 'Open-Meteo request failed')
    t.assert_equals(response.headers['x-cache'], nil)
end
