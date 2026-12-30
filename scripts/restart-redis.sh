#!/bin/bash
# Sells while the first Redis master is dead, restarts the whole Redis-only stack
# and checks that nothing sold is forgotten. Needs a fresh `make up-redis`.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
dc() { docker compose -f compose.redis.yml "$@" 2>/dev/null; }
master() { dc exec -T sentinel-1 redis-cli -p 26379 sentinel get-master-addr-by-name wr | head -1 | tr -d '\r'; }
sold() { # confirmed claims in the current master, over all events
  local ip; ip=$(master)
  dc exec -T "redis-${ip##*.1}" redis-cli eval "
    local n = 0
    for _, id in ipairs(redis.call('SMEMBERS', 'wr:r:events')) do
      for _, v in ipairs(redis.call('HVALS', 'wr:{' .. id .. '}:r:claims')) do
        if string.sub(v, 1, 10) == 'confirmed:' then n = n + 1 end
      end
    end
    return n" 0 | tr -dc 0-9
}
go build -o bin/wrload ./cmd/wrload
old=$(master)
dc kill "redis-${old##*.1}" >/dev/null
for _ in $(seq 30); do [ "$(master)" != "$old" ] && break; sleep 1; done
sleep 3
./bin/wrload -url http://127.0.0.1:18091 -users 200 -capacity 50 -rate 100 -workers 50 -timeout 40s | tail -1
before=$(sold)
echo "sold after losing $old: $before; restarting everything"
dc stop -t 3 >/dev/null; dc start >/dev/null
sleep 12
after=$(sold)
echo "sold after the restart: $after (master $(master))"
[ -n "$before" ] && [ "$before" -ge 50 ] && [ "$before" = "$after" ] && echo PASS || { echo FAIL; exit 1; }
