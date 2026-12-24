-- fleet_pool_put (Console v2 Phase E2, das-fleet-control Req 7.2): replace a Desired_Pool if nobody else did.
--
-- KEYS[1] = das:fleet:pool:{name}   (string: JSON)
-- ARGV[1] = expected version (integer >= 0; 0 = none stored yet)
-- ARGV[2] = document (JSON object, already validated); the script sets its version
--
-- Returns {"OK", new version} or {"VERSION_CONFLICT", current version}.

local expected = tonumber(ARGV[1])
if expected == nil then error('fleet_pool_put: bad expected version') end
local raw = redis.call('GET', KEYS[1])
local current = 0
if raw then current = tonumber(cjson.decode(raw)['version']) or 0 end
if expected ~= current then return {'VERSION_CONFLICT', current} end
local doc = cjson.decode(ARGV[2])
doc['version'] = current + 1
redis.call('SET', KEYS[1], cjson.encode(doc))
return {'OK', current + 1}
