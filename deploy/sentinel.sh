#!/bin/sh
# Sentinel rewrites its own configuration, so it needs a writable copy.
cat > /data/sentinel.conf <<CONF
port 26379
sentinel monitor wr ${WR_MASTER_IP:-10.213.7.11} 6379 2
sentinel down-after-milliseconds wr 2000
sentinel failover-timeout wr 10000
sentinel parallel-syncs wr 1
CONF
exec redis-sentinel /data/sentinel.conf
