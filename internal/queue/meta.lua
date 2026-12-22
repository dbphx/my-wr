-- KEYS: meta. Returns seq, ceiling, epoch and whether this Redis owns the event.
local meta = redis.call('HMGET', KEYS[1], 'owner', 'seq', 'ceiling', 'epoch')
local info = redis.call('INFO', 'server') .. redis.call('INFO', 'replication')
local owner = string.match(info, 'run_id:(%w+)') .. ':' .. string.match(info, 'master_replid:(%w+)')
return { tonumber(meta[2] or '0'), tonumber(meta[3] or '0'), tonumber(meta[4] or '0'), meta[1] == owner and 1 or 0 }
