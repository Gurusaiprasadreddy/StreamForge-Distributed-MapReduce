-- Close the current window; with last=1 also mark ingestion finished.
-- KEYS: job hash, reduce stream     ARGV: job prefix, job id, expected offset, last
local job = KEYS[1]
if redis.call('HGET', job, 'status') ~= 'running' then return 0 end
if redis.call('HGET', job, 'offset') ~= ARGV[3] then return 0 end
if redis.call('HGET', job, 'ingest_done') == '1' then return 0 end
local w = redis.call('HGET', job, 'window')
local win = ARGV[1] .. ':win:' .. w
local total = redis.call('HGET', win, 'maps_total')
if total then
  redis.call('HSET', win, 'sealed', 1)
  redis.call('HINCRBY', job, 'window', 1)
  maybe_start_reduce(job, win, KEYS[2], ARGV[2], w)
end
if ARGV[4] == '1' then
  redis.call('HSET', job, 'ingest_done', 1)
  maybe_finish_job(job)
end
return 1
