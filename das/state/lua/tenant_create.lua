-- tenant_create (Console v2 Phase D3, das-config-store Req 7.1): add a run-time tenant.
--
-- KEYS[1] = das:tenants
-- ARGV[1] = tenant id (validated by the Gateway, never a configured tenant or "default")
-- ARGV[2] = channel to publish {"tenant", "action"} on
--
-- Returns {"OK"} or {"EXISTS"}.

if redis.call('SADD', KEYS[1], ARGV[1]) == 0 then return {'EXISTS'} end
redis.call('PUBLISH', ARGV[2], cjson.encode({tenant = ARGV[1], action = 'create_tenant'}))
return {'OK'}
