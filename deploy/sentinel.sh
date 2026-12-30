#!/bin/sh
# Sentinel rewrites its own configuration, so it needs a writable copy.
# With WR_KEEP_ROLES a restart remembers which Redis was elected master.
if [ -z "$WR_KEEP_ROLES" ] || [ ! -f /data/sentinel.conf ]; then
cat > /data/sentinel.conf <<CONF
port 26379
sentinel monitor wr ${WR_MASTER_IP:-10.213.7.11} 6379 2
sentinel down-after-milliseconds wr 2000
sentinel failover-timeout wr 10000
sentinel parallel-syncs wr 1
CONF
fi
exec redis-sentinel /data/sentinel.conf
