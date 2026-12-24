-- KEYS: users, owner. ARGV: expected server or '', user1, replace1, number1, ...
-- Stores numbers from the log; whoever was stored first wins. Returns each user's number.
local info = redis.call('INFO', 'server') .. redis.call('INFO', 'replication')
local me = string.match(info, 'run_id:(%w+)') .. ':' .. string.match(info, 'master_replid:(%w+)')
if ARGV[1] ~= '' then
  if ARGV[1] ~= me then return redis.error_reply('RECOVERING') end
elseif redis.call('GET', KEYS[2]) ~= me then
  return redis.error_reply('RECOVERING')
end
local out = {}
for i = 2, #ARGV, 3 do
  local no = redis.call('HGET', KEYS[1], ARGV[i])
  if not no or no == ARGV[i + 1] then
    no = ARGV[i + 2]
    redis.call('HSET', KEYS[1], ARGV[i], no)
  end
  out[#out + 1] = tonumber(no)
end
return out
