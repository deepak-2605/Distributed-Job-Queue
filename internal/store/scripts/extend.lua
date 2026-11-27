-- extend: push a lease deadline out, only for the current lease holder.
--
-- KEYS: 1 job hash, 2 inflight set, 3 stats hash
-- ARGV: 1 job id, 2 lease token, 3 extend ms
-- Returns {1, new deadline}, {-1} if the job is gone, {-2} if the token is
-- stale or the job is not active.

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

local deadline = now + tonumber(ARGV[3])
redis.call('HSET', KEYS[1], 'deadline', deadline)
redis.call('ZADD', KEYS[2], deadline, ARGV[1])
return {1, deadline}
