-- ARGV: 'serve', number. Calls everyone up to it; never goes back or past the last number issued.
local e = redis.call('HMGET', k.event, 'serving', 'seq')
local no = math.min(tonumber(ARGV[2]), tonumber(e[2]))
if no > tonumber(e[1]) then
  redis.call('HSET', k.event, 'serving', no)
end
return 1
