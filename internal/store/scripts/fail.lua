-- fail: a worker's Nack, or the reaper reclaiming an expired lease. The job
-- either retries after a delay or, out of attempts, moves to the dead set.
--
-- The caller computes the delay from the job's attempts (backoff policy
-- lives in Go). That is safe because attempts only change on lease, and a
-- lease also changes the token, which this script checks.
--
-- KEYS: 1 job hash, 2 inflight set, 3 delayed set, 4 dead set, 5 stats hash
-- ARGV: 1 job id, 2 lease token, 3 retry delay ms, 4 error message,
--       5 '1' when called by the reaper (only act if the lease has expired)
-- Returns {1, run_at} retrying, {2, dead_at} dead, {-1} job gone,
--         {-2} stale token or not active, {-3} lease not expired (reaper only).

local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local reaper = ARGV[5] == '1'

local f = redis.call('HMGET', KEYS[1], 'state', 'token', 'attempts', 'max_attempts', 'deadline')
if not f[1] then
  return {-1}
end
if f[1] ~= 'active' or f[2] ~= ARGV[2] then
  -- A reaper losing a race with an ack is normal, not a stale worker.
  if not reaper then
    redis.call('HINCRBY', KEYS[5], 'stale_rejected', 1)
  end
  return {-2}
end
if reaper and tonumber(f[5]) > now then
  return {-3} -- extended since the reaper looked
end

redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HSET', KEYS[1], 'last_error', ARGV[4])
redis.call('HDEL', KEYS[1], 'deadline')

if tonumber(f[3]) >= tonumber(f[4]) then
  redis.call('HSET', KEYS[1], 'state', 'dead', 'dead_at', now)
  redis.call('ZADD', KEYS[4], now, ARGV[1])
  return {2, now}
end

local run_at = now + tonumber(ARGV[3])
redis.call('HSET', KEYS[1], 'state', 'delayed', 'run_at', run_at)
redis.call('ZADD', KEYS[3], run_at, ARGV[1])
redis.call('HINCRBY', KEYS[5], 'retried', 1)
return {1, run_at}
