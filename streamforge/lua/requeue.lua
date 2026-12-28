-- Take a pending task away from a dead or failing worker and queue it again.
-- Safe to call twice: only the caller whose XACK succeeds re-adds the task.
-- KEYS: stream    ARGV: global prefix, entry id, max attempts, reason
-- Returns: 0 nothing to do, 1 requeued, 2 job failed (attempts used up)
local entry = redis.call('XRANGE', KEYS[1], ARGV[2], ARGV[2])[1]
if ack(KEYS[1], ARGV[2]) == 0 or not entry then return 0 end
local f = {}
for i = 1, #entry[2], 2 do f[entry[2][i]] = entry[2][i + 1] end
local prefix = ARGV[1] .. ':j:' .. f.job
local job, win = prefix, prefix .. ':win:' .. f.w
if is_done(job, win, f.kind, f.n) then return 0 end
if tonumber(f.attempt) >= tonumber(ARGV[3]) then
  redis.call('HSET', job, 'status', 'failed', 'finished', string.format('%.3f', now()),
             'error', f.kind .. ' ' .. f.w .. '/' .. f.n .. ': ' .. ARGV[4])
  return 2
end
redis.call('XADD', KEYS[1], '*', 'job', f.job, 'kind', f.kind, 'w', f.w, 'n', f.n,
           'records', f.records, 'attempt', f.attempt + 1, 'spec', f.spec)
redis.call('HINCRBY', job, 'retries', 1)
return 1
