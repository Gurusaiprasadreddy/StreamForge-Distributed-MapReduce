-- Atomically store a map task's output and acknowledge it. First commit wins.
-- KEYS: job hash, map stream, reduce stream, cluster-wide record counter
-- ARGV: job prefix, job id, entry id, w, n, ms, spec, records, then (partition, json) pairs
local job, prefix, w, n = KEYS[1], ARGV[1], ARGV[4], ARGV[5]
local win = prefix .. ':win:' .. w
ack(KEYS[2], ARGV[3])
if is_done(job, win, 'map', n) then
  redis.call('HINCRBY', job, 'duplicates', 1)
  return 0
end
for i = 9, #ARGV, 2 do
  redis.call('HSET', prefix .. ':mo:' .. w .. ':' .. ARGV[i], n, ARGV[i + 1])
end
record_commit(job, prefix, win, 'map', n, ARGV[6], ARGV[7])
redis.call('HINCRBY', job, 'records_done', ARGV[8])
redis.call('INCRBY', KEYS[4], ARGV[8])
redis.call('HINCRBY', win, 'maps_done', 1)
redis.call('DEL', prefix .. ':chunk:' .. w .. ':' .. n)
maybe_start_reduce(job, win, KEYS[3], ARGV[2], w)
return 1
