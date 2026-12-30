-- Put in front of every script. KEYS: prefix of the event's keys, set of event ids.
local k = {}
for _, name in ipairs({ 'event', 'users', 'touch', 'owner', 'tickets', 'claims', 'held', 'recent' }) do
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

-- A claim is stored as state:expires:user. The user comes last because it may contain colons.
local function load_claim(id)
  local v = redis.call('HGET', k.claims, id)
  if not v then return nil end
  local st, expires, user = string.match(v, '^(%a+):(%d+):(.*)$')
  return { id = id, state = st, expires = tonumber(expires), user = user }
end
local function save_claim(c)
  redis.call('HSET', k.claims, c.id, c.state .. ':' .. string.format('%.0f', c.expires) .. ':' .. c.user)
end
-- Takes a held slot back.
local function drop(c, st)
  redis.call('ZREM', k.held, c.id)
  redis.call('HDEL', k.owner, c.user)
  c.state = st
  save_claim(c)
  redis.call('HINCRBY', k.event, 'free', 1)
end
-- An expired slot rests this long before someone else may take it.
local abandoned = '(' .. string.format('%.0f', now - 5000)
