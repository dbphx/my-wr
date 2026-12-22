-- KEYS: meta. ARGV: epoch, base, ceiling. Makes this Redis the owner of (base, ceiling].
local epoch = tonumber(redis.call('HGET', KEYS[1], 'epoch') or '0')
if epoch >= tonumber(ARGV[1]) then
  return redis.error_reply('STALE epoch ' .. epoch)
end
local info = redis.call('INFO', 'server') .. redis.call('INFO', 'replication')
local owner = string.match(info, 'run_id:(%w+)') .. ':' .. string.match(info, 'master_replid:(%w+)')
redis.call('HSET', KEYS[1], 'owner', owner, 'epoch', ARGV[1], 'seq', ARGV[2], 'ceiling', ARGV[3])
return 1
