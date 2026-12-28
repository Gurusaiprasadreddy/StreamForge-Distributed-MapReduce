-- Append one input chunk to the current window and advance the source offset.
-- KEYS: job hash, map stream
-- ARGV: key prefix of the job, job id, expected offset, new offset, records, payload
-- Returns the window number, or -1 if another ingester already moved the offset.
local job = KEYS[1]
if redis.call('HGET', job, 'status') ~= 'running' then return -1 end
if redis.call('HGET', job, 'offset') ~= ARGV[3] then return -1 end
local w = redis.call('HGET', job, 'window')
local win = ARGV[1] .. ':win:' .. w
redis.call('HSETNX', win, 'status', 'open')
local m = redis.call('HINCRBY', win, 'maps_total', 1) - 1
redis.call('SET', ARGV[1] .. ':chunk:' .. w .. ':' .. m, ARGV[6])
redis.call('XADD', KEYS[2], '*', 'job', ARGV[2], 'kind', 'map', 'w', w, 'n', m,
           'records', ARGV[5], 'attempt', 1, 'spec', 0)
redis.call('HSET', job, 'offset', ARGV[4])
redis.call('HINCRBY', job, 'maps_total', 1)
redis.call('HINCRBY', job, 'records_in', ARGV[5])
return tonumber(w)
