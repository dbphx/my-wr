-- ARGV: 'supply', window in ms. Returns reusable slots and the claims made within the window.
redis.call('ZREMRANGEBYSCORE', k.recent, '-inf', now - tonumber(ARGV[2]))
return { tonumber(redis.call('HGET', k.event, 'free')) + redis.call('ZCOUNT', k.held, '-inf', abandoned),
  redis.call('ZCARD', k.recent) }
