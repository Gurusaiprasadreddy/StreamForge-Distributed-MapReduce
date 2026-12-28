-- Atomically merge a reduce task's output into the running result and acknowledge it.
-- KEYS: job hash, reduce stream
-- ARGV: job prefix, job id, entry id, w, n, ms, spec, merge op, then (key, value) pairs
local job, prefix, w, n = KEYS[1], ARGV[1], ARGV[4], ARGV[5]
local win = prefix .. ':win:' .. w
ack(KEYS[2], ARGV[3])
if is_done(job, win, 'reduce', n) then
  redis.call('HINCRBY', job, 'duplicates', 1)
  return 0
end
local res = prefix .. ':res:' .. n
for i = 9, #ARGV, 2 do
  local k, v = ARGV[i], ARGV[i + 1]
  if ARGV[8] == 'sum' then
    redis.call('HINCRBYFLOAT', res, k, v)
  else
    local old = redis.call('HGET', res, k)
    if not old or tonumber(v) > tonumber(old) then redis.call('HSET', res, k, v) end
  end
end
record_commit(job, prefix, win, 'reduce', n, ARGV[6], ARGV[7])
redis.call('DEL', prefix .. ':mo:' .. w .. ':' .. n)
local done = redis.call('HINCRBY', win, 'reduces_done', 1)
if done == tonumber(redis.call('HGET', job, 'partitions')) then
  redis.call('HSET', win, 'status', 'done')
  redis.call('EXPIRE', win, 3600)
  redis.call('DEL', win .. ':done')
  redis.call('HINCRBY', job, 'windows_done', 1)
  maybe_finish_job(job)
end
return 1
