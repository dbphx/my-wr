-- ARGV: 'confirm', 'heartbeat' or 'release', claim id. Returns state, expiry and user.
local c = load_claim(ARGV[2])
if not c then
  return redis.error_reply('NOT_FOUND')
end
local e = redis.call('HMGET', k.event, 'mode', 'hold')
local op, held = ARGV[1], c.state == 'held'
if op == 'confirm' then
  if e[1] ~= 'inventory' then
    return redis.error_reply('WRONG_MODE')
  end
  if held then -- accepted after expiry while nobody else has the slot
    redis.call('ZREM', k.held, c.id)
    c.state = 'confirmed'
    save_claim(c)
  end
  if c.state == 'confirmed' then
    return { c.state, c.expires, c.user }
  end
elseif op == 'heartbeat' then
  if e[1] ~= 'session' then
    return redis.error_reply('WRONG_MODE')
  end
  if held and c.expires > now then
    c.expires = now + tonumber(e[2]) * 1000
    save_claim(c)
    redis.call('ZADD', k.held, c.expires, c.id)
    return { c.state, c.expires, c.user }
  end
elseif op == 'release' then
  if held then
    drop(c, 'released')
  end
  if c.state == 'released' then
    return { c.state, c.expires, c.user }
  end
  if c.state == 'confirmed' then
    return redis.error_reply('CONFIRMED')
  end
end
return redis.error_reply('EXPIRED')
