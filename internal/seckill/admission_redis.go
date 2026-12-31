package seckill

import "github.com/redis/go-redis/v9"

// A malformed or stale control key must never make an otherwise valid order
// fail. Keep the original decimal limit string for exact reporting to Go.
const readBudgetLua = `
local function read_budget(key, version, now, maximum)
    local value = redis.pcall('GET', key)
    if type(value) ~= 'string' or #value > 256 then return nil end
    local stamp, limit, tag = string.match(value, '^([1-9]%d*) ([1-9]%d*) (.+)$')
    if tag ~= version or #stamp > 15 or #limit > 16 then return nil end
    local at = tonumber(stamp)
    if at > now or now - at > 2000 or tonumber(limit) > maximum then return nil end
    return limit, at
end
`

// Only ordinary, saleable new V2 orders reach this branch. Return the actual
// mode even on hard overload, without changing the caller's outcome or ID.
var reserveAdaptiveStock = redis.NewScript(redisQuotaFenceLua + redisRebalanceDemandLua +
	"local rebalance = false\n" + reservationReadLua + reservationAvailabilityLua + readBudgetLua + `
local budget_limit = read_budget(KEYS[7], ARGV[11], now, tonumber(ARGV[9]))
local function reserve()
` + reservationHardLimitsLua + `
if budget_limit then
    local hot_pending = tonumber(budget_limit)
` + hotLimitsLua + `
end
` + reservationCommitLua + `
end
local result = reserve()
result[3] = budget_limit or '0'
return result
`)

// In every Worker script KEYS[1:3] are the shared confirmation ZSET, budget
// and loss marker. A known loss invalidates the entire affected five seconds,
// including any publication concurrently computed from a previous snapshot.
const feedbackClockLua = `
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local function invalidate()
    redis.call('DEL', KEYS[2])
    redis.call('SET', KEYS[3], '1', 'PX', 5000)
    return redis.error_reply('invalid admission feedback')
end
local function prune()
    local size = redis.pcall('ZCARD', KEYS[1])
    if type(size) ~= 'number' or size > 65536 or redis.call('ZCOUNT', KEYS[1], '(' .. now, '+inf') > 0 then
        redis.call('DEL', KEYS[1])
        return false
    end
    redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - 5000)
    return true
end
`

// Translate each monotonic queue residence time to the slot primary's clock.
// Never refresh the timestamp of a duplicate, including on a lost reply.
var recordAdmissionSamples = redis.NewScript(feedbackClockLua + `
if ARGV[2] == '1' then
    redis.call('DEL', KEYS[2])
    redis.call('SET', KEYS[3], '1', 'PX', 5000)
end
if #ARGV == 2 then return 0 end
if math.abs(now - tonumber(ARGV[1])) > 250 or not prune() then return invalidate() end
local args = {}
for i = 3, #ARGV, 3 do
    local elapsed = tonumber(ARGV[i+1])
    local at = now - elapsed
    if elapsed < 0 or elapsed >= 5000 or tonumber(ARGV[i+2]) > at then return invalidate() end
    args[#args+1] = at
    args[#args+1] = ARGV[i]
end
local added = redis.call('ZADD', KEYS[1], 'NX', unpack(args))
if redis.call('ZCARD', KEYS[1]) > 65536 then
    redis.call('DEL', KEYS[1])
    return invalidate()
end
redis.call('PEXPIRE', KEYS[1], 6000)
return added
`)

var sampleAdmissionWindow = redis.NewScript(feedbackClockLua + `
if redis.call('EXISTS', KEYS[3]) == 1 then return redis.error_reply('incomplete admission window') end
if math.abs(now - tonumber(ARGV[1])) > 250 or not prune() then return invalidate() end
local oldest = redis.pcall('ZRANGE', KEYS[4], 0, 0, 'WITHSCORES')
if oldest.err then return invalidate() end
local age = 0
if oldest[2] then
    local score = tonumber(oldest[2])
    if not score or score <= 0 or score ~= math.floor(score) or score > now + tonumber(ARGV[2]) then
        return invalidate()
    end
    age = now + tonumber(ARGV[2]) - score
end
return {now, redis.call('ZCARD', KEYS[1]), age}
`)

// Compare and publish atomically. Within a Redis UTC second the first
// snapshot wins. Neither a late writer nor a duplicate renews its lease.
var publishAdmissionBudget = redis.NewScript(feedbackClockLua + readBudgetLua + `
local at = tonumber(ARGV[1])
if redis.call('EXISTS', KEYS[3]) == 1 or at > now or now - at > 250 then
    return redis.error_reply('stale admission snapshot')
end
local maximum = tonumber(ARGV[4])
local previous, stamp = read_budget(KEYS[2], ARGV[3], now, maximum)
if stamp and math.floor(stamp / 1000) >= math.floor(at / 1000) then return 0 end
local limit = tonumber(ARGV[2])
if not limit or limit < 1 or limit > maximum or limit ~= math.floor(limit) then return invalidate() end
redis.call('SET', KEYS[2], ARGV[1] .. ' ' .. ARGV[2] .. ' ' .. ARGV[3], 'PX', 3000)
return 1
`)
