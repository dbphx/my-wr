-- ARGV: 'create', mode, capacity, rate, hold, id
--    or 'patch', state, states it may come from, capacity, rate, hold; '' keeps a value.
if ARGV[1] == 'create' then
  if state then
    return redis.error_reply('EXISTS')
  end
  redis.call('SADD', KEYS[2], ARGV[6])
  redis.call('HSET', k.event, 'mode', ARGV[2], 'state', 'scheduled', 'capacity', ARGV[3], 'free', ARGV[3],
    'rate', ARGV[4], 'hold', ARGV[5], 'serving', 0, 'seq', 0)
  return 1
end
if ARGV[2] ~= '' then
  if not string.find(ARGV[3], ',' .. state .. ',', 1, true) then
    return redis.error_reply('BAD_TRANSITION')
  end
end
if ARGV[4] ~= '' then -- before anything is written: a refusal must change nothing
  local has = redis.call('HMGET', k.event, 'capacity', 'free')
  local capacity, free = tonumber(has[1]), tonumber(has[2])
  local less = capacity - tonumber(ARGV[4])
  local spare = free + redis.call('ZCOUNT', k.held, '-inf', abandoned)
  if less > spare then
    return redis.error_reply('CAPACITY ' .. capacity - spare)
  end
  if less > free then
    for _, id in ipairs(redis.call('ZRANGE', k.held, 0, less - free - 1)) do
      drop(load_claim(id), 'lost')
    end
  end
  redis.call('HINCRBY', k.event, 'free', -less)
  redis.call('HSET', k.event, 'capacity', ARGV[4])
end
if ARGV[2] ~= '' then
  if ARGV[2] == 'closed' and state ~= 'closed' then
    redis.call('HSET', k.event, 'closed_at', now)
  end
  redis.call('HSET', k.event, 'state', ARGV[2])
end
if ARGV[5] ~= '' then
  redis.call('HSET', k.event, 'rate', ARGV[5])
end
if ARGV[6] ~= '' then
  redis.call('HSET', k.event, 'hold', ARGV[6])
end
return 1
