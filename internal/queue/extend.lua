-- KEYS: meta. ARGV: epoch, ceiling.
local meta = redis.call('HMGET', KEYS[1], 'owner', 'epoch', 'ceiling')
local info = redis.call('INFO', 'server') .. redis.call('INFO', 'replication')
local owner = string.match(info, 'run_id:(%w+)') .. ':' .. string.match(info, 'master_replid:(%w+)')
if meta[1] ~= owner or meta[2] ~= ARGV[1] then
  return redis.error_reply('STALE owner or epoch')
end
if tonumber(ARGV[2]) > tonumber(meta[3]) then
  redis.call('HSET', KEYS[1], 'ceiling', ARGV[2])
end
return 1
