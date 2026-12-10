-- key_put (Console v2 Phase D3, das-config-store Req 8.1, 8.4): store a new Managed_Key, and on a rotation revoke the
-- old one in the same step.
--
-- KEYS[1] = das:keys:{sha256}              (hash: the new key's record)
-- KEYS[2] = das:keys:fingerprints          (hash: fingerprint -> sha256, every Managed_Key)
-- KEYS[3] = das:tenant:{t}:keys            (set of fingerprints)
-- KEYS[4] = das:tenants                    (set of run-time tenants)
-- KEYS[5] = das:keys:{old sha256}          (only on a rotation)
-- ARGV[1] = sha256 of the new key
-- ARGV[2] = fingerprint of the new key
-- ARGV[3] = tenant
-- ARGV[4] = scopes, comma-separated
-- ARGV[5] = lifetime in ms (integer >= 0; 0 = never expires)
-- ARGV[6] = fingerprint of the caller (created_by, and revoked_by on a rotation)
-- ARGV[7] = "1" when the tenant must be a run-time tenant (in KEYS[4]); "0" when the Gateway already knows it
-- ARGV[8] = channel to publish {"fingerprint", "action"} on
--
-- The key value is never passed in. Returns {"OK", created_at, expires_at or ""}, {"FINGERPRINT_TAKEN"} (the caller
-- draws another key), {"NO_TENANT"}, {"NOT_FOUND"} or {"KEY_REVOKED"} (a rotation of a missing or revoked key).

if ARGV[7] == '1' and redis.call('SISMEMBER', KEYS[4], ARGV[3]) == 0 then return {'NO_TENANT'} end
if KEYS[5] ~= nil then
  if redis.call('EXISTS', KEYS[5]) == 0 then return {'NOT_FOUND'} end
  if redis.call('HEXISTS', KEYS[5], 'revoked_at') == 1 then return {'KEY_REVOKED'} end
end
if redis.call('HEXISTS', KEYS[2], ARGV[2]) == 1 or redis.call('EXISTS', KEYS[1]) == 1 then
  return {'FINGERPRINT_TAKEN'}
end

local lifetime = tonumber(ARGV[5])
if lifetime == nil or lifetime < 0 then error('key_put: bad lifetime') end
local _, ms = server_time()
local created = iso_ms(ms)
local expires = ''
if lifetime > 0 then expires = iso_ms(ms + lifetime) end

local fields = {'fingerprint', ARGV[2], 'tenant', ARGV[3], 'scopes', ARGV[4], 'created_at', created,
                'created_by', ARGV[6]}
if expires ~= '' then
  table.insert(fields, 'expires_at')
  table.insert(fields, expires)
end
redis.call('HSET', KEYS[1], unpack(fields))
redis.call('HSET', KEYS[2], ARGV[2], ARGV[1])
redis.call('SADD', KEYS[3], ARGV[2])

local action = 'create'
if KEYS[5] ~= nil then
  redis.call('HSET', KEYS[5], 'revoked_at', created, 'revoked_by', ARGV[6])
  action = 'rotate'
end
redis.call('PUBLISH', ARGV[8], cjson.encode({fingerprint = ARGV[2], action = action}))
return {'OK', created, expires}
