#!/bin/sh
# Writes .env with fresh random keys for the local stack. Never overwrites.
set -eu
cd "$(dirname "$0")/.."
[ -e .env ] && { echo ".env already exists"; exit 0; }
key() { go run ./cmd/waitingroom keygen; }
sign=$(key); user=$(key)
umask 077
cat > .env <<ENV
WR_SIGNING_SEED=$(echo "$sign" | sed -n 's/^seed=//p')
WR_USER_PUBLIC_KEY=$(echo "$user" | sed -n 's/^public=//p')
WR_PARTNER_KEY=$(openssl rand -hex 24)
WR_ADMIN_KEY=$(openssl rand -hex 24)
# Stands in for the main system's private key; only the load tool uses it.
WR_DEV_USER_SEED=$(echo "$user" | sed -n 's/^seed=//p')
ENV
echo "wrote .env"
