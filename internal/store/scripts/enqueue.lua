-- enqueue: create a job, or return the existing job for a repeated
-- idempotency key.
--
-- KEYS: 1 job hash, 2 ready set for the job's priority, 3 delayed set,
--       4 idempotency key, 5 signal list, 6 sequence counter
-- ARGV: 1 job id, 2 queue, 3 payload, 4 priority (1-3), 5 max attempts,
--       6 delay ms, 7 '1' if an idempotency key was given, 8 its TTL ms
-- Returns {1, id} when created, {0, existing id} for a duplicate.

local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

if ARGV[7] == '1' then
  local existing = redis.call('GET', KEYS[4])
  if existing then
    return {0, existing}
  end
  redis.call('SET', KEYS[4], ARGV[1], 'PX', ARGV[8])
end

local delay = tonumber(ARGV[6])
local run_at = now + delay
local state = 'ready'
if delay > 0 then
  state = 'delayed'
end

redis.call('HSET', KEYS[1],
  'id', ARGV[1], 'queue', ARGV[2], 'payload', ARGV[3], 'priority', ARGV[4],
  'state', state, 'attempts', 0, 'max_attempts', ARGV[5], 'token', 0,
  'created_at', now, 'run_at', run_at)

if delay > 0 then
  redis.call('ZADD', KEYS[3], run_at, ARGV[1])
else
  -- Score by a per-queue sequence so jobs are strictly FIFO within a priority.
  redis.call('ZADD', KEYS[2], redis.call('INCR', KEYS[6]), ARGV[1])
  -- Wake one long-polling Lease; the list is capped so it can't grow unbounded.
  redis.call('LPUSH', KEYS[5], '1')
  redis.call('LTRIM', KEYS[5], 0, 63)
end

return {1, ARGV[1]}
