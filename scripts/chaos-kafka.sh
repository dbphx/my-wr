#!/bin/bash
# scripts/chaos.sh for the Kafka variant: kills the Redis master, the API that
# calls numbers and the broker that leads the command log.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
dc() { docker compose -f compose.kafka.yml "$@" 2>/dev/null; }
restore() { dc start redis-1 redis-2 api-1 api-2 kafka-1 kafka-2 kafka-3 >/dev/null || true; }
trap restore EXIT

go build -o bin/wrload ./cmd/wrload
./bin/wrload -url http://127.0.0.1:18090 -users "${USERS:-8000}" -capacity "${CAPACITY:-1500}" -rate 100 -arrive 35s -timeout 100s & load=$!
sleep 10
master=$(dc exec -T sentinel-1 redis-cli -p 26379 sentinel get-master-addr-by-name wr | head -1 | tr -d '\r')
[ "$master" = 10.213.8.11 ] && node=redis-1 || node=redis-2
echo "t+10s kill redis master ($node)"; dc kill "$node" >/dev/null
sleep 8
for a in api-1 api-2; do
  if dc exec -T $a wget -qO- http://127.0.0.1:8080/metrics | grep -q '^wr_controller_leader 1'; then
    echo "t+18s kill calling api ($a)"; dc kill $a >/dev/null; break
  fi
done
sleep 2
leader=$(dc exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 \
  --describe --topic wr-commands | sed -n 's/.*Leader: \([0-9]\).*/\1/p')
echo "t+22s kill broker leading the command log (kafka-$leader)"; dc kill "kafka-$leader" >/dev/null
sleep 6
echo "t+28s bring everything back"; restore
wait $load
echo "joins replayed into redis:"
dc logs --no-log-prefix api-1 api-2 | grep 'replayed joins' | tail -3
