#!/bin/sh
# Redis for the stack where it holds the only copy. Sentinel writes role changes
# into this file, so it is only created once: starting with the first roles again
# would make an old master erase what was sold after it died.
conf=/data/redis.conf
if [ ! -f $conf ]; then
  cat > $conf <<CONF
dir /data
appendonly yes
appendfsync always
maxmemory ${WR_MAXMEMORY:-1gb}
maxmemory-policy noeviction
repl-diskless-sync-delay 0
CONF
  [ -z "$WR_REPLICA_OF" ] || echo "replicaof $WR_REPLICA_OF 6379" >> $conf
fi
exec redis-server $conf
