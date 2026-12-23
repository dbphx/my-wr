#!/bin/bash
# Kills the Redis master, the leading controller and one API while people join
# and buy, then checks that nothing was duplicated or oversold. About a minute.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
dc() { docker compose "$@" 2>/dev/null; }
restore() { dc start redis-1 redis-2 api-1 controller-1 controller-2 >/dev/null || true; }
trap restore EXIT

go build -o bin/wrload ./cmd/wrload
# WRLOAD_ARGS="-url http://127.0.0.1:8787 -admin-url http://127.0.0.1:8088" goes through the Worker.
# shellcheck disable=SC2086
./bin/wrload ${WRLOAD_ARGS:-} -users "${USERS:-8000}" -capacity "${CAPACITY:-1500}" -rate 100 -arrive 35s -timeout 100s & load=$!
sleep 10
master=$(dc exec -T sentinel-1 redis-cli -p 26379 sentinel get-master-addr-by-name wr | head -1 | tr -d '\r')
[ "$master" = 10.213.7.11 ] && node=redis-1 || node=redis-2
echo "t+10s kill redis master ($node)"; dc kill "$node" >/dev/null
sleep 8
for c in controller-1 controller-2; do
  if dc exec -T $c wget -qO- http://127.0.0.1:8080/metrics | grep -q '^wr_controller_leader 1'; then
    echo "t+18s kill leading controller ($c)"; dc kill $c >/dev/null; break
  fi
done
sleep 4
echo "t+22s kill api-1"; dc kill api-1 >/dev/null
sleep 4
echo "t+26s bring everything back"; restore
wait $load
echo "slots in postgres:"
dc exec -T postgres psql -U wr -Atc "SELECT s.state, count(*) FROM slots s JOIN (SELECT id FROM events ORDER BY created_at DESC LIMIT 1) e ON e.id=s.event_id GROUP BY 1"
echo "ranges installed / gaps:"
dc exec -T postgres psql -U wr -Atc "SELECT epoch, issued, serving, (SELECT string_agg(from_no||'-'||to_no, ', ') FROM event_gaps g WHERE g.event_id=e.id) FROM events e ORDER BY created_at DESC LIMIT 1"
