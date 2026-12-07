-- This file is required automatically by luatest.
-- Add common configuration here.

local fio = require('fio')
local t = require('luatest')
local cartridge_helpers = require('cartridge.test-helpers')

local helper = {}

helper.root = fio.dirname(fio.abspath(package.search('init')))
helper.datadir = fio.pathjoin(helper.root, 'tmp', 'db_test')
helper.server_command = fio.pathjoin(helper.root, 'init.lua')

helper.cluster = cartridge_helpers.Cluster:new({
    server_command = helper.server_command,
    -- Teardown removes the cluster directory while Luatest still uses helper.datadir.
    datadir = fio.pathjoin(helper.datadir, 'cluster'),
    -- The default base of 8080 would assign ports 8081–8085, which the dev cluster uses.
    base_http_port = 18080,
    env = {TARANTOOL_BUCKET_COUNT = '2'},
    use_vshard = true,
    -- Let Cartridge promote a storage replica when its leader stops.
    failover = 'eventual',
    replicasets = {
        {
            alias = 'router',
            uuid = cartridge_helpers.uuid('a'),
            roles = {'vshard-router', 'app.roles.router'},
            servers = {
                { instance_uuid = cartridge_helpers.uuid('a', 1), alias = 'router' },
            },
        },
        {
            alias = 'storage-a',
            uuid = cartridge_helpers.uuid('b'),
            roles = {'vshard-storage', 'app.roles.storage'},
            vshard_group = 'default',
            weight = 1,
            servers = {
                { instance_uuid = cartridge_helpers.uuid('b', 1) },
                { instance_uuid = cartridge_helpers.uuid('b', 2) },
            },
        },
        {
            alias = 'storage-b',
            uuid = cartridge_helpers.uuid('c'),
            roles = {'vshard-storage', 'app.roles.storage'},
            vshard_group = 'default',
            weight = 1,
            servers = {
                { instance_uuid = cartridge_helpers.uuid('c', 1) },
                { instance_uuid = cartridge_helpers.uuid('c', 2) },
            },
        },
    }
})

function helper.drop_space_on_cluster(cluster, space_name)
    assert(cluster ~= nil)
    for _, server in ipairs(cluster.servers) do
        server.net_box:eval([[
            local space_name = ...
            local space = box.space[space_name]
            if space ~= nil and not box.cfg.read_only then
                space:drop()
            end
        ]], {space_name})
    end
end

function helper.stop_cluster(cluster)
    assert(cluster ~= nil)
    cluster:stop()
    fio.rmtree(cluster.datadir)
end

t.before_suite(function()
    fio.rmtree(helper.datadir)
    fio.mktree(helper.datadir)
    box.cfg({work_dir = helper.datadir})
end)

return helper
