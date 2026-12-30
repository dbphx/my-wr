#!/bin/bash
# Same load on Redis + Postgres, Kafka + Redis and Redis alone. Only one stack runs
# at a time; each is measured twice, in mirrored order. With CHAOS=1 also breaks all.
set -euo pipefail
cd "$(dirname "$0")/.."
./scripts/dev-env.sh
set -a; . ./.env; set +a
docker compose build -q api-1
dc() { local f=$1; shift; docker compose -f "$f" "$@" 2>/dev/null; }
run() { # name, compose file, network, chaos script
  echo "== $1"
  dc "$2" up -d --wait nginx $([ "$2" = compose.yml ] && echo controller-1 controller-2) sentinel-2 sentinel-3
  sleep 10 # let start-up work and a possible Redis failover settle
  # Inside the network: 500 connections through Docker's port forwarding on a
  # Mac stall for 200 ms and more, which hides the difference being measured.
  docker run --rm --network "$3" --entrypoint wrload -e WR_ADMIN_KEY -e WR_PARTNER_KEY -e WR_DEV_USER_SEED my-wr:dev \
    -url http://nginx -users "${USERS:-100000}" -capacity 10000 -rate 5000 -timeout 120s || true
  echo "memory: $(docker stats --no-stream --format '{{.MemUsage}}' $(dc "$2" ps -q) | awk '{v=$1; if (v ~ /GiB/) m=1024; else if (v ~ /KiB/) m=1/1024; else m=1; s+=v*m} END{printf "%.0f MiB", s}')"
  if [ -n "${CHAOS:-}" ]; then "$4" || true; fi
  dc "$2" stop
}
pg() { run "redis+postgres" compose.yml my-wr ./scripts/chaos.sh; }
kafka() { run "kafka+redis" compose.kafka.yml my-wr-kafka ./scripts/chaos-kafka.sh; }
redis() { run "redis only" compose.redis.yml my-wr-redis ./scripts/chaos-redis.sh; }
pg; kafka; redis; redis; kafka; pg
