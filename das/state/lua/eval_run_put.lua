-- eval_run_put (Console v2 Phase F2, das-quality Req 3.5 to 3.7): store one Eval_Run, once per digest, and keep at
-- most `keep` of them.
--
-- KEYS[1] = das:evalruns            (sorted set: run id scored by recorded_at ms)
-- KEYS[2] = das:evalruns:digests    (hash: digest -> run id)
-- KEYS[3] = das:evalrun:{id}        (hash: meta, report, at, digest)
-- ARGV[1] = run id   ARGV[2] = digest   ARGV[3] = meta JSON   ARGV[4] = report   ARGV[5] = keep
--
-- The report is stored as it is given: this script never decodes it (cjson would rewrite its floats). The keys of
-- other runs are built from the prefix of KEYS[3], which is only safe on a single Redis primary, as for the
-- per-Request keys of _common.lua.
--
-- Returns {"OK", id, at} or {"EXISTS", id of the stored run, its at}.

local id = ARGV[1]
local digest = ARGV[2]
local keep = tonumber(ARGV[5])
if keep == nil or keep < 1 then error('eval_run_put: bad keep') end
local suffix = string.len(id)
if string.sub(KEYS[3], -suffix) ~= id then error('eval_run_put: KEYS[3] does not end with the run id') end
local prefix = string.sub(KEYS[3], 1, string.len(KEYS[3]) - suffix)

local existing = redis.call('HGET', KEYS[2], digest)
if existing then
  local at = redis.call('HGET', prefix .. existing, 'at')
  if at then return {'EXISTS', existing, tonumber(at)} end
  redis.call('HDEL', KEYS[2], digest)  -- a digest left by a run that is gone
end

local _, ms = server_time()
redis.call('HSET', KEYS[3], 'meta', ARGV[3], 'report', ARGV[4], 'at', string.format('%d', ms), 'digest', digest)
redis.call('ZADD', KEYS[1], ms, id)
redis.call('HSET', KEYS[2], digest, id)

while redis.call('ZCARD', KEYS[1]) > keep do
  local oldest = redis.call('ZRANGE', KEYS[1], 0, 0)[1]
  local key = prefix .. oldest
  local old_digest = redis.call('HGET', key, 'digest')
  if old_digest and redis.call('HGET', KEYS[2], old_digest) == oldest then
    redis.call('HDEL', KEYS[2], old_digest)
  end
  redis.call('DEL', key)
  redis.call('ZREM', KEYS[1], oldest)
end

return {'OK', id, ms}
