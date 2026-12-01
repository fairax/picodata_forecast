local t = require('luatest')
local g = t.group('integration_api')

local helper = require('test.helper')
local http_server = require('http.server')
local json = require('json')

local HOURLY_VARIABLES = {'temperature_2m', 'relative_humidity_2m'}

local function forecast_for(latitude, longitude)
    return {
        latitude = latitude,
        longitude = longitude,
        hourly = {
            time = {'2024-01-01T00:00'},
            temperature_2m = {latitude},
            relative_humidity_2m = {50},
        },
    }
end

local function start_upstream()
    local upstream = http_server.new('127.0.0.1', 0)
    upstream:route({method = 'GET', path = '/v1/forecast'}, function(req)
        local query = req:query_param()
        if query.latitude == '90' then
            return {status = 503, body = 'Mock upstream unavailable'}
        end

        local latitudes = query.latitude:split(',')
        local longitudes = query.longitude:split(',')
        local forecasts = {}
        for i, latitude in ipairs(latitudes) do
            local forecast = forecast_for(tonumber(latitude), tonumber(longitudes[i]))
            if i > 1 then
                forecast.location_id = i - 1
            end
            table.insert(forecasts, forecast)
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
        forecast_router = {upstream_url = upstream_url, hourly = HOURLY_VARIABLES},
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
end

g.test_forecast_rejects_invalid_queries = function(cg)
    local server = cg.cluster.main_server
    for _, query in ipairs({
        'latitude=1',
        'latitude=1,2&longitude=10',
        'latitude=invalid&longitude=10',
        'latitude=1&longitude=10&hourly=temperature_2m',
    }) do
        local response = server:http_request('get', '/forecast?' .. query, {raise = false})
        t.assert_equals(response.status, 400, query)
        t.assert_equals(response.headers['x-cache'], nil, query)
    end
end

g.test_forecast_reports_upstream_failure = function(cg)
    local response = cg.cluster.main_server:http_request(
        'get', '/forecast?latitude=90&longitude=10', {raise = false}
    )
    t.assert_equals(response.status, 503)
    t.assert_equals(response.body, 'Open-Meteo request failed')
    t.assert_equals(response.headers['x-cache'], nil)
end
