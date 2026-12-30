-- ARGV: 'join', user1, replace1, user2, replace2, ... Returns one number per user.
local seq = tonumber(redis.call('HGET', k.event, 'seq'))
local start, out = seq, {}
for i = 2, #ARGV, 2 do
  local no = redis.call('HGET', k.users, ARGV[i])
  if not no or no == ARGV[i + 1] then
    seq = seq + 1
    no = seq
    redis.call('HSET', k.users, ARGV[i], no)
  end
  out[#out + 1] = tonumber(no)
end
if seq > start then
  redis.call('HSET', k.event, 'seq', seq)
end
return out
