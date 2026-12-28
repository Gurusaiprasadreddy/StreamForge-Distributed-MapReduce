-- Shared helpers, prepended to the scripts that need them.
local function now()
  local t = redis.call('TIME')
  return t[1] + t[2] / 1000000
end

-- The shuffle barrier: when a sealed window has all its maps, queue its reduces.
local function maybe_start_reduce(job, win, stream, job_id, w)
  if redis.call('HGET', win, 'sealed') ~= '1' then return end
  if redis.call('HGET', win, 'maps_done') ~= redis.call('HGET', win, 'maps_total') then return end
  redis.call('HSET', win, 'status', 'reducing')
  local parts = tonumber(redis.call('HGET', job, 'partitions'))
  for r = 0, parts - 1 do
    redis.call('XADD', stream, '*', 'job', job_id, 'kind', 'reduce', 'w', w, 'n', r,
               'records', 0, 'attempt', 1, 'spec', 0)
  end
  redis.call('HINCRBY', job, 'reduces_total', parts)
end

local function maybe_finish_job(job)
  if redis.call('HGET', job, 'ingest_done') == '1'
     and redis.call('HGET', job, 'windows_done') == redis.call('HGET', job, 'window') then
    redis.call('HSET', job, 'status', 'completed', 'finished', string.format('%.3f', now()))
  end
end

-- Acknowledge and drop a task entry. Returns 1 if it was still pending.
local function ack(stream, id)
  local n = redis.call('XACK', stream, 'workers', id)
  redis.call('XDEL', stream, id)
  return n
end

-- Has this task already been committed (or is it no longer wanted)?
local function is_done(job, win, kind, n)
  if redis.call('HGET', job, 'status') ~= 'running' then return true end
  local status = redis.call('HGET', win, 'status')
  if kind == 'map' then
    if status ~= 'open' then return true end
  elseif status ~= 'reducing' then
    return true
  end
  return redis.call('SISMEMBER', win .. ':done', kind .. ':' .. n) == 1
end

local function record_commit(job, prefix, win, kind, n, ms, spec)
  redis.call('SADD', win .. ':done', kind .. ':' .. n)
  local d = prefix .. ':ms:' .. kind
  redis.call('LPUSH', d, ms)
  redis.call('LTRIM', d, 0, 99)
  redis.call('HINCRBY', job, kind .. 's_done', 1)
  if spec == '1' then redis.call('HINCRBY', job, 'backup_wins', 1) end
end
