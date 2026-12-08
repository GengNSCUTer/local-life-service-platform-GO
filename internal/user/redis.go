package user

import "github.com/redis/go-redis/v9"

func codeKey(phone string) string {
	return "login:code:{" + phone + "}"
}

// The cooldown survives successful login and applies across API instances.
var issueCode = redis.NewScript(`
if redis.call('EXISTS', KEYS[2]) == 1 then
    return 0
end
redis.call('HSET', KEYS[1], 'code', ARGV[1], 'attempts', 0)
redis.call('PEXPIRE', KEYS[1], ARGV[2])
redis.call('SET', KEYS[2], '1', 'PX', ARGV[3])
return 1
`)

// A successful verification consumes the code in the same Redis operation.
var consumeCode = redis.NewScript(`
local code = redis.call('HGET', KEYS[1], 'code')
if not code then
    return 0
end
if code == ARGV[1] then
    redis.call('DEL', KEYS[1])
    return 1
end
if redis.call('HINCRBY', KEYS[1], 'attempts', 1) >= tonumber(ARGV[2]) then
    redis.call('DEL', KEYS[1])
end
return 0
`)
