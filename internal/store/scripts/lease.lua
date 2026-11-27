-- lease: promote due delayed jobs, then hand out up to max_jobs jobs, each
-- with a fresh fencing token and a lease deadline.
--
-- KEYS: 1-3 ready sets for priority 1 (high), 2 (normal), 3 (low),
--       4 delayed set, 5 inflight set, 6 sequence counter, 7 pick counter
-- ARGV: 1 job key prefix, 2 visibility ms, 3 worker id, 4 max jobs,
--       5 max delayed jobs to promote per call
-- Returns a list of {id, token, deadline, payload, priority, attempts,
--                    max_attempts, created_at, run_at}.

local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local prefix = ARGV[1]

-- Promote delayed jobs (scheduled, or backing off) whose time has come.
local due = redis.call('ZRANGEBYSCORE', KEYS[4], '-inf', now, 'LIMIT', 0, tonumber(ARGV[5]))
for _, id in ipairs(due) do
  redis.call('ZREM', KEYS[4], id)
  local prio = tonumber(redis.call('HGET', prefix .. id, 'priority'))
  if prio then
    redis.call('ZADD', KEYS[prio], redis.call('INCR', KEYS[6]), id)
    redis.call('HSET', prefix .. id, 'state', 'ready')
  end
end

-- Weighted priority: out of every 10 picks, 6 try high first, 3 normal
-- first, 1 low first. Each falls back to the other levels, so no level
-- starves and no pick is wasted while any job is ready.
local orders = {{1, 2, 3}, {2, 1, 3}, {3, 1, 2}}
local vis = tonumber(ARGV[2])
local out = {}

for _ = 1, tonumber(ARGV[4]) do
  local slot = redis.call('INCR', KEYS[7]) % 10
  local order = orders[1]
  if slot == 9 then
    order = orders[3]
  elseif slot >= 6 then
    order = orders[2]
  end

  local id = nil
  for _, p in ipairs(order) do
    local popped = redis.call('ZPOPMIN', KEYS[p])
    if popped[1] then
      id = popped[1]
      break
    end
  end
  if not id then
    break
  end

  local key = prefix .. id
  if redis.call('EXISTS', key) == 1 then
    local token = redis.call('HINCRBY', key, 'token', 1)
    local attempts = redis.call('HINCRBY', key, 'attempts', 1)
    local deadline = now + vis
    redis.call('HSET', key, 'state', 'active', 'worker', ARGV[3], 'deadline', deadline)
    redis.call('ZADD', KEYS[5], deadline, id)
    local f = redis.call('HMGET', key, 'payload', 'priority', 'max_attempts', 'created_at', 'run_at')
    out[#out + 1] = {id, token, deadline, f[1], f[2], attempts, f[3], f[4], f[5]}
  end
end

return out
