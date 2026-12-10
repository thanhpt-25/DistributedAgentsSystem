-- config_put (Console v2 Phase D2, das-config-store Req 4.2, 4.3): store a new Config_Version of one scope.
--
-- KEYS[1] = das:config:{scope}:active    (string: the active version, absent = 0)
-- KEYS[2] = das:config:{scope}:history   (list of JSON, newest first)
-- KEYS[3] = das:config:{scope}:v         (prefix of each version's key: das:config:{scope}:v{n})
-- ARGV[1] = scope
-- ARGV[2] = expected active version (integer >= 0; If-Match)
-- ARGV[3] = document (JSON, already validated by the Gateway)
-- ARGV[4] = versions to keep (integer >= 1)
-- ARGV[5] = meta JSON: {fingerprint, note, action, from_version}; the script adds version, parent and at
-- ARGV[6] = channel to publish {"scope", "version"} on
--
-- The active version is always the newest, so the new one is active + 1 and a rollback is a new version too.
-- History and version keys beyond the newest ARGV[4] are dropped. Returns {"OK", n} or {"VERSION_CONFLICT", current}.

local current = tonumber(redis.call('GET', KEYS[1]) or '0')
local expected = tonumber(ARGV[2])
local keep = tonumber(ARGV[4])
if expected == nil or keep == nil or keep < 1 then error('config_put: bad expected version or keep') end
if expected ~= current then return {'VERSION_CONFLICT', current} end

local n = current + 1
local _, ms = server_time()
local meta = cjson.decode(ARGV[5])
meta['version'] = n
meta['parent'] = current
meta['at'] = iso_ms(ms)

redis.call('SET', KEYS[3] .. n, ARGV[3])
redis.call('SET', KEYS[1], n)
redis.call('LPUSH', KEYS[2], cjson.encode(meta))
redis.call('LTRIM', KEYS[2], 0, keep - 1)
if n - keep >= 1 then redis.call('DEL', KEYS[3] .. (n - keep)) end
redis.call('PUBLISH', ARGV[6], cjson.encode({scope = ARGV[1], version = n}))
return {'OK', n}
