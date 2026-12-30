-- KEYS: tickets, claims. ARGV: number. Runs without common.lua because it only reads.
-- Returns 1 when the ticket was exchanged and its slot is gone.
local id = redis.call('HGET', KEYS[1], ARGV[1])
if not id then
  return 0
end
local st, expires = string.match(redis.call('HGET', KEYS[2], id), '^(%a+):(%d+):')
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + tonumber(time[2]) / 1000
if st == 'confirmed' or st == 'held' and tonumber(expires) > now then
  return 0
end
return 1
