-- KEYS: users, owner. ARGV: ttl seconds, server that was filled or ''.
-- Returns this server's identity and whether its copy of the log is complete.
local info = redis.call('INFO', 'server') .. redis.call('INFO', 'replication')
local me = string.match(info, 'run_id:(%w+)') .. ':' .. string.match(info, 'master_replid:(%w+)')
if ARGV[2] == me then
  redis.call('SET', KEYS[2], me)
end
redis.call('EXPIRE', KEYS[1], ARGV[1])
redis.call('EXPIRE', KEYS[2], ARGV[1])
return { me, redis.call('GET', KEYS[2]) == me and 1 or 0 }
