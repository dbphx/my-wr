-- ARGV: 'claim', user, number, new claim id. Returns the claim's id and expiry.
local e = redis.call('HMGET', k.event, 'serving', 'mode', 'hold', 'free')
if state ~= 'open' then
  return redis.error_reply('NOT_OPEN')
end
if tonumber(ARGV[3]) > tonumber(e[1]) then
  return redis.error_reply('NOT_CALLED')
end
local mine = redis.call('HGET', k.owner, ARGV[2])
if mine then
  mine = load_claim(mine)
  if mine.state == 'confirmed' then
    return redis.error_reply('CONFIRMED')
  end
  if mine.expires > now then
    return { mine.id, mine.expires }
  end
end
if redis.call('HEXISTS', k.tickets, ARGV[3]) == 1 then
  return redis.error_reply('EXPIRED')
end
local free = tonumber(e[4])
if mine then
  drop(mine, 'lost')
  free = free + 1
end
if free == 0 then
  local old = redis.call('ZRANGEBYSCORE', k.held, '-inf', abandoned, 'LIMIT', 0, 1)[1]
  if old then
    drop(load_claim(old), 'lost')
  elseif e[2] == 'inventory' and redis.call('ZCARD', k.held) == 0 then
    return redis.error_reply('SOLD_OUT')
  else
    return redis.error_reply('NO_SLOT')
  end
end
local c = { id = ARGV[4], state = 'held', expires = now + tonumber(e[3]) * 1000, user = ARGV[2] }
save_claim(c)
redis.call('HINCRBY', k.event, 'free', -1)
redis.call('ZADD', k.held, c.expires, c.id)
redis.call('ZADD', k.recent, now, c.id)
redis.call('HSET', k.owner, c.user, c.id)
redis.call('HSET', k.tickets, ARGV[3], c.id)
return { c.id, c.expires }
