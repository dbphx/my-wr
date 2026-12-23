#!/bin/bash
# Sends the same load through nginx alone and through the Worker, and counts
# what reaches the API. Runs each twice, in mirrored order. Needs `make up`.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
origin=http://127.0.0.1:8088
[ -d worker/node_modules ] || (cd worker && npm ci)
go build -o bin/wrload ./cmd/wrload
TICKET_PUBLIC_KEY=$(go run ./cmd/waitingroom pubkey) worker/node_modules/.bin/workerd serve worker/bench.capnp & pid=$!
trap 'kill $pid 2>/dev/null' EXIT
for _ in $(seq 50); do curl -so /dev/null http://127.0.0.1:8789/ && break; sleep 0.2; done

# Requests handled by the API so far, for one route.
count() {
  for a in api-1 api-2; do docker compose exec -T $a wget -qO- http://127.0.0.1:8080/metrics 2>/dev/null; done |
    awk -v r="$1" '/^wr_http_request_seconds_count/ && index($0, r) {n+=$NF} END{print n+0}'
}
measure() { # name, url
  local s c start; s=$(count /status); c=$(count /claims\"); start=$SECONDS
  echo "== $1"
  ./bin/wrload -url "$2" -admin-url $origin -users "${USERS:-20000}" -capacity 3000 -rate 1000 \
    -workers 200 -impatient -status 5s -timeout 60s
  echo "api:    status=$(($(count /status) - s)) claims=$(($(count /claims\") - c)) in $((SECONDS - start))s"
  # Separate run: measuring the delay polls the API itself and would skew the counts.
  ./bin/wrload -url "$2" -admin-url $origin -users 2000 -capacity 2000 -rate 200 -workers 50 -lag -timeout 60s | grep -E '^(lag|FAIL)'
}
for t in nginx worker worker nginx; do
  [ $t = nginx ] && measure "nginx" $origin || measure "worker" http://127.0.0.1:8789
done
