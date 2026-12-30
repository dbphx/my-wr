#!/bin/bash
# Runs the Worker locally in Cloudflare's runtime, in front of the local stack
# or whatever ORIGIN points at.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
key=$(go run ./cmd/waitingroom pubkey)
cd worker
[ -d node_modules ] || npm ci
WRANGLER_SEND_METRICS=false exec npx wrangler dev --var "TICKET_PUBLIC_KEY:$key" --var "ORIGIN:${ORIGIN:-http://127.0.0.1:8088}"
