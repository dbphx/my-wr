#!/bin/bash
# scripts/chaos.sh for the Redis-only variant: kills the Redis master and the API
# that calls numbers, then counts the slots in Redis.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
dc() { docker compose -f compose.redis.yml "$@" 2>/dev/null; }
restore() { dc start redis-1 redis-2 redis-3 api-1 api-2 >/dev/null || true; }
trap restore EXIT
master() { dc exec -T sentinel-1 redis-cli -p 26379 sentinel get-master-addr-by-name wr | head -1 | tr -d '\r'; }

go build -o bin/wrload ./cmd/wrload
# shellcheck disable=SC2086
./bin/wrload ${WRLOAD_ARGS:--url http://127.0.0.1:18091} -users "${USERS:-8000}" -capacity "${CAPACITY:-1500}" -rate 100 -arrive 35s -timeout 100s & load=$!
sleep 10
ip=$(master); node=redis-${ip##*.1}
echo "t+10s kill redis master ($node)"; dc kill "$node" >/dev/null
sleep 8
for a in api-1 api-2; do
  if dc exec -T $a wget -qO- http://127.0.0.1:8080/metrics | grep -q '^wr_controller_leader 1'; then
    echo "t+18s kill calling api ($a)"; dc kill $a >/dev/null; break
  fi
done
sleep 8
echo "t+26s bring everything back"; restore
result=0; wait $load || result=$?
ip=$(master); node=redis-${ip##*.1}
echo "slots in redis ($node is master now):"
slots=$(dc exec -T "$node" redis-cli --raw eval "
  local out = {}
  for _, id in ipairs(redis.call('SMEMBERS', 'wr:r:events')) do
    local p = 'wr:{' .. id .. '}:r:'
    local e = redis.call('HMGET', p .. 'event', 'capacity', 'free')
    local held, confirmed = redis.call('ZCARD', p .. 'held'), 0
    for _, v in ipairs(redis.call('HVALS', p .. 'claims')) do
      if string.sub(v, 1, 10) == 'confirmed:' then confirmed = confirmed + 1 end
    end
    out[#out + 1] = id .. ': capacity ' .. e[1] .. ' = free ' .. e[2] .. ' + held ' .. held .. ' + confirmed ' .. confirmed ..
      (tonumber(e[1]) == tonumber(e[2]) + held + confirmed and ' (ok)' or ' (WRONG)')
  end
  return out" 0) || result=1
echo "$slots"
# No answer is a failure too, and so is a sale missing from Redis.
case $slots in *WRONG* | '') result=1 ;; esac
newest=$(grep '^load-' <<<"$slots" | sort | tail -1)
[[ $newest == *"confirmed ${CAPACITY:-1500} (ok)" ]] || { echo "FAIL: expected ${CAPACITY:-1500} confirmed in the newest event"; result=1; }
exit $result
