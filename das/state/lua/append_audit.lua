-- append_audit (Console v2 Phase D1, das-config-store Req 1.3, 1.4): store one Audit_Entry.
--
-- KEYS[1] = das:audit
-- KEYS[2] = das:tenant:{t}:audit   (optional: absent when the entry has no tenant)
-- ARGV[1] = retention in ms (integer > 0)
-- ARGV[2..] = field, value, ...    (only non-null fields)
--
-- Both streams are trimmed by age (MINID now - retention, by Redis TIME; exact: audit volume is low). MINID cannot be combined
-- with MAXLEN in one XADD. Returns {"OK", <id of the global entry>}.

local retention = tonumber(ARGV[1])
if not retention or retention <= 0 then error('append_audit: retention must be a positive integer') end
local _, ms = server_time()
local cutoff = ms - retention
if cutoff < 0 then cutoff = 0 end
cutoff = string.format('%d', cutoff)

local fields = {}
for i = 2, #ARGV do fields[#fields + 1] = ARGV[i] end
if #fields == 0 or #fields % 2 ~= 0 then error('append_audit: fields must be non-empty pairs') end

local id = redis.call('XADD', KEYS[1], 'MINID', cutoff, '*', unpack(fields))
if KEYS[2] then
  redis.call('XADD', KEYS[2], 'MINID', cutoff, '*', unpack(fields))
end
return {'OK', id}
