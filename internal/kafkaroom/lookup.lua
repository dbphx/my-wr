-- KEYS: users, owner. ARGV: user1, replace1, ... Returns each user's number, 0 when one must be issued.
local info = redis.call('INFO', 'server') .. redis.call('INFO', 'replication')
local me = string.match(info, 'run_id:(%w+)') .. ':' .. string.match(info, 'master_replid:(%w+)')
if redis.call('GET', KEYS[2]) ~= me then
  return redis.error_reply('RECOVERING')
end
local out = {}
for i = 1, #ARGV, 2 do
  local no = redis.call('HGET', KEYS[1], ARGV[i])
  out[#out + 1] = (no and no ~= ARGV[i + 1]) and tonumber(no) or 0
end
return out
