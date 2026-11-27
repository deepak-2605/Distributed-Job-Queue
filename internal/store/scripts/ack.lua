-- ack: mark a job done, only for the current lease holder.
--
-- KEYS: 1 job hash, 2 inflight set, 3 stats hash
-- ARGV: 1 job id, 2 lease token, 3 retention ms for the done job
-- Returns {1}, {-1} if the job is gone, {-2} if the token is stale or the
-- job is not active (for example a second ack, or the lease was reaped).

local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local f = redis.call('HMGET', KEYS[1], 'state', 'token')
if not f[1] then
  return {-1}
end
if f[1] ~= 'active' or f[2] ~= ARGV[2] then
  redis.call('HINCRBY', KEYS[3], 'stale_rejected', 1)
  return {-2}
end

redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HSET', KEYS[1], 'state', 'done', 'done_at', now)
redis.call('HDEL', KEYS[1], 'deadline')
redis.call('PEXPIRE', KEYS[1], ARGV[3])
redis.call('HINCRBY', KEYS[3], 'done', 1)
return {1}
