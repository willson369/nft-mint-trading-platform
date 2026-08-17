-- Atomic inventory deduct + purchase qualification check.
-- KEYS[1] = stock key          e.g. nft:stock:{collectionId}
-- KEYS[2] = buyer set key      e.g. nft:buyers:{collectionId}
-- KEYS[3] = order idempotent   e.g. nft:order:{requestId}
-- ARGV[1] = userId
-- ARGV[2] = qty (integer >= 1)
-- ARGV[3] = maxPerUser (integer >= 1)
-- ARGV[4] = order TTL seconds
--
-- Returns:
--   {1, remaining}           success
--   {0, "SOLD_OUT"}          not enough stock
--   {-1, "LIMIT_EXCEEDED"}   user purchase limit
--   {-2, "DUPLICATE"}        idempotent replay
--   {-3, "INVALID"}          bad args

local stockKey = KEYS[1]
local buyerKey = KEYS[2]
local orderKey = KEYS[3]
local userId = ARGV[1]
local qty = tonumber(ARGV[2])
local maxPerUser = tonumber(ARGV[3])
local orderTTL = tonumber(ARGV[4])

if (not qty) or qty < 1 or (not maxPerUser) or maxPerUser < 1 then
  return {-3, "INVALID"}
end

if redis.call("EXISTS", orderKey) == 1 then
  return {-2, "DUPLICATE"}
end

local bought = tonumber(redis.call("HGET", buyerKey, userId) or "0")
if bought + qty > maxPerUser then
  return {-1, "LIMIT_EXCEEDED"}
end

local stock = tonumber(redis.call("GET", stockKey) or "0")
if stock < qty then
  return {0, "SOLD_OUT"}
end

local remaining = redis.call("DECRBY", stockKey, qty)
redis.call("HSET", buyerKey, userId, bought + qty)
redis.call("SET", orderKey, userId .. ":" .. qty, "EX", orderTTL)
return {1, remaining}
