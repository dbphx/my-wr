-- KEYS: meta, users. ARGV: user1, replace1, user2, replace2, ...
-- Returns one number per user; 0 means the reserved range is used up.
local info = redis.call('INFO', 'server') .. redis.call('INFO', 'replication')
local owner = string.match(info, 'run_id:(%w+)') .. ':' .. string.match(info, 'master_replid:(%w+)')
local meta = redis.call('HMGET', KEYS[1], 'owner', 'seq', 'ceiling')
if meta[1] ~= owner then
  return redis.error_reply('RECOVERING')
end
local start = tonumber(meta[2])
local seq, ceiling, out = start, tonumber(meta[3]), {}
for i = 1, #ARGV, 2 do
  local no = redis.call('HGET', KEYS[2], ARGV[i])
  if no and no ~= ARGV[i + 1] then
    out[#out + 1] = tonumber(no)
  elseif seq >= ceiling then
    out[#out + 1] = 0
  else
    seq = seq + 1
    redis.call('HSET', KEYS[2], ARGV[i], string.format('%.0f', seq))
    out[#out + 1] = seq
  end
end
if seq > start then
  redis.call('HSET', KEYS[1], 'seq', string.format('%.0f', seq))
end
return out
