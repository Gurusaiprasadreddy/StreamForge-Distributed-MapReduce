-- Queue one speculative copy of a slow task; the original keeps running.
-- KEYS: stream    ARGV: global prefix, entry id
local entry = redis.call('XRANGE', KEYS[1], ARGV[2], ARGV[2])[1]
if not entry then return 0 end
local f = {}
for i = 1, #entry[2], 2 do f[entry[2][i]] = entry[2][i + 1] end
local job = ARGV[1] .. ':j:' .. f.job
local win = job .. ':win:' .. f.w
if is_done(job, win, f.kind, f.n) then return 0 end
if redis.call('HSETNX', win, 'backup:' .. f.kind .. ':' .. f.n, 1) == 0 then return 0 end
redis.call('XADD', KEYS[1], '*', 'job', f.job, 'kind', f.kind, 'w', f.w, 'n', f.n,
           'records', f.records, 'attempt', f.attempt, 'spec', 1)
redis.call('HINCRBY', job, 'backups', 1)
return 1
