#!/bin/bash
# Sends the same load through nginx alone, through a simulated Cloudflare CDN
# and through the Worker, counting what reaches the API. Each runs twice, in
# mirrored order; MODES="cdn cdn" picks some and WORKERS=4 runs more Worker
# processes. PROCS=4 gives every front layer that many processes and measures
# only throughput; without it, the API and nginx are then taken away and status
# is asked for again.
set -euo pipefail
cd "$(dirname "$0")/.."
./scripts/dev-env.sh
set -a; . ./.env; set +a
docker compose build -q api-1
export TICKET_PUBLIC_KEY=$(docker run --rm -e WR_SIGNING_SEED my-wr:dev pubkey)
dc() { docker compose -f compose.yml -f compose.cloudflare.yml "$@"; }
dc build -q worker
n=${PROCS:-${WORKERS:-1}} # workerd is single-threaded; each process also has its own CursorHolder
dc up -d --wait --scale worker=$n nginx controller-1 controller-2 sentinel-2 sentinel-3 cdn-1 cdn-2 nginx-n worker 2>/dev/null
trap 'dc stop 2>/dev/null' EXIT
sleep 10 # let start-up work settle

# Requests handled by the API so far, for one route.
count() {
  for a in api-1 api-2; do dc exec -T $a wget -qO- http://127.0.0.1:8080/metrics 2>/dev/null; done |
    awk -v r="$1" '/^wr_http_request_seconds_count/ && index($0, r) {n+=$NF} END{print n+0}'
}
# Inside the network: Docker's port forwarding on a Mac would hide the differences.
load() {
  docker run --rm --network my-wr --entrypoint wrload -e WR_ADMIN_KEY -e WR_PARTNER_KEY -e WR_DEV_USER_SEED \
    my-wr:dev -admin-url http://nginx "$@" || true
}
measure() { # name, url
  local s c start; s=$(count /status); c=$(count /claims\"); start=$SECONDS
  echo "== $1"
  load -url "$2" -users "${USERS:-20000}" -capacity 3000 -rate 1000 -workers 200 -impatient -status 5s -timeout 60s
  echo "api:    status=$(($(count /status) - s)) claims=$(($(count /claims\") - c)) in $((SECONDS - start))s"
  [ -z "${PROCS:-}" ] || return 0
  # Separate run: measuring the delay polls the API itself and would skew the counts.
  load -url "$2" -users 2000 -capacity 2000 -rate 200 -workers 50 -lag -timeout 60s | grep -E '^(lag|FAIL)'
}
nginx=http://nginx cdn=http://cdn-1,http://cdn-2 worker=$(seq -f "http://my-wr-worker-%g:8789" -s , "$n" | sed "s/,$//")
[ -z "${PROCS:-}" ] || { nginx=http://nginx-n cdn=http://cdn-1; }
for t in ${MODES:-nginx cdn worker worker cdn nginx}; do measure $t "${!t}"; done

[ -z "${PROCS:-}" ] || exit 0
echo "== outage"
dc run --rm events >/dev/null 2>&1
ask() {
  for t in nginx cdn-1 my-wr-worker-1:8789; do # one process, as they share no memory here
    printf '%s: %s -> ' "$1" "$t"
    dc exec -T cdn-2 curl -s -m 8 -o /dev/null -w '%{http_code}\n' "http://$t/events/demo/status" || true
  done
}
sleep 2; ask "all up"
dc stop api-1 api-2 2>/dev/null; sleep 5; ask "API down"
dc stop nginx 2>/dev/null; sleep 5; ask "API and nginx down"
