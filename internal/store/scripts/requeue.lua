-- requeue: move dead jobs back with their attempts reset. They go to the
-- delayed set due now, so the next lease promotes them.
--
-- KEYS: 1 dead set, 2 delayed set
-- ARGV: 1 job key prefix, 2.. job ids
-- Returns the number of jobs requeued (ids not in the dead set are skipped).

local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local n = 0
for i = 2, #ARGV do
  local id = ARGV[i]
  if redis.call('ZREM', KEYS[1], id) == 1 then
    redis.call('HSET', ARGV[1] .. id, 'state', 'delayed', 'attempts', 0, 'run_at', now)
    redis.call('HDEL', ARGV[1] .. id, 'dead_at')
    redis.call('ZADD', KEYS[2], now, id)
    n = n + 1
  end
end
return n
