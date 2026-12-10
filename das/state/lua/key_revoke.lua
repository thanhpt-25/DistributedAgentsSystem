-- key_revoke (Console v2 Phase D3, das-config-store Req 8.4): revoke one Managed_Key. Idempotent.
--
-- KEYS[1] = das:keys:{sha256}
-- ARGV[1] = fingerprint of the caller (revoked_by)
-- ARGV[2] = channel to publish {"fingerprint", "action"} on
-- ARGV[3] = fingerprint of the key (for the message)
--
-- Returns {"OK", revoked_at} (the first revocation's time when it was already revoked) or {"NOT_FOUND"}.

if redis.call('EXISTS', KEYS[1]) == 0 then return {'NOT_FOUND'} end
local done = redis.call('HGET', KEYS[1], 'revoked_at')
if done then return {'OK', done} end
local _, ms = server_time()
local at = iso_ms(ms)
redis.call('HSET', KEYS[1], 'revoked_at', at, 'revoked_by', ARGV[1])
redis.call('PUBLISH', ARGV[2], cjson.encode({fingerprint = ARGV[3], action = 'revoke'}))
return {'OK', at}
