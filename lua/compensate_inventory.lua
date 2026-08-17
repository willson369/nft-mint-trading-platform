-- Atomic compensate: restore stock after MQ_FULL / chain mint final failure.
-- KEYS[1] = stock key
-- KEYS[2] = buyer hash key
-- KEYS[3] = order idempotent key
-- ARGV[1] = userId
-- ARGV[2] = qty
--
-- Returns:
--   {1, remaining}     compensated
--   {-2, "NO_ORDER"}   order marker missing (already compensated / never deducted)
--   {-3, "INVALID"}

local stockKey = KEYS[1]
local buyerKey = KEYS[2]
local orderKey = KEYS[3]
local userId = ARGV[1]
local qty = tonumber(ARGV[2])

if (not qty) or qty < 1 then
  return {-3, "INVALID"}
end

if redis.call("EXISTS", orderKey) == 0 then
  return {-2, "NO_ORDER"}
end

redis.call("DEL", orderKey)
local bought = tonumber(redis.call("HGET", buyerKey, userId) or "0")
if bought >= qty then
  redis.call("HSET", buyerKey, userId, bought - qty)
else
  redis.call("HDEL", buyerKey, userId)
end
local remaining = redis.call("INCRBY", stockKey, qty)
return {1, remaining}
