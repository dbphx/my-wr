#!/bin/bash
# The same sale without a draw, with one, and with one while the Redis master is
# killed right before the opening. About a minute. Needs `make up`.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
dc() { docker compose "$@" 2>/dev/null; }
restore() { dc start redis-1 redis-2 >/dev/null || true; }
trap restore EXIT
go build -o bin/wrdraw ./cmd/wrdraw
echo "== without a draw"; ./bin/wrdraw -draw=false
echo "== with a draw"; ./bin/wrdraw
master=$(dc exec -T sentinel-1 redis-cli -p 26379 sentinel get-master-addr-by-name wr | head -1 | tr -d '\r')
[ "$master" = 10.213.7.11 ] && node=redis-1 || node=redis-2
echo "== with a draw, redis master ($node) killed right before the opening"
./bin/wrdraw -before-open "docker compose kill $node"
