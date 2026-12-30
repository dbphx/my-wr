-- Put in front of every script. KEYS: prefix of the event's keys, set of event ids.
local k = {}
for _, name in ipairs({ 'event', 'users', 'touch' }) do
  k[name] = KEYS[1] .. name
end
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local state = redis.call('HGET', k.event, 'state')
if not state and ARGV[1] ~= 'create' then
  return redis.error_reply('NOT_FOUND')
end
-- WAIT covers only what its own connection wrote. Without this write, repeating
-- an answer that no replica has yet would look confirmed.
redis.call('INCR', k.touch)
