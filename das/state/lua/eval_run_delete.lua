-- eval_run_delete (Console v2 Phase F2, das-quality F-D1): remove one Eval_Run with its digest.
--
-- KEYS[1] = das:evalruns   KEYS[2] = das:evalruns:digests   KEYS[3] = das:evalrun:{id}
-- ARGV[1] = run id
--
-- Returns 1 when the run was removed, 0 when there was none.

local id = ARGV[1]
local digest = redis.call('HGET', KEYS[3], 'digest')
local removed = redis.call('ZREM', KEYS[1], id)
if digest and redis.call('HGET', KEYS[2], digest) == id then
  redis.call('HDEL', KEYS[2], digest)
end
local deleted = redis.call('DEL', KEYS[3])
if removed + deleted > 0 then return 1 end
return 0
