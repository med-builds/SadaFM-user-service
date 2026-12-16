#!/bin/sh
set -eu
PG_BIN=/usr/lib/postgresql/16/bin
export PGDATA=/tmp/sadafm-native-pg
mkdir -p "$PGDATA" /tmp/sadafm-native-redis
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  "$PG_BIN/initdb" -D "$PGDATA" -U sadafm --auth-local=trust --auth-host=trust
fi
"$PG_BIN/pg_ctl" -D "$PGDATA" -o "-h 127.0.0.1 -k /tmp -c shared_buffers=16MB -c max_connections=30" -w start
if ! "$PG_BIN/psql" -h 127.0.0.1 -U sadafm -d postgres -Atc "SELECT 1 FROM pg_database WHERE datname='sadafm'" | grep -qx 1; then
  "$PG_BIN/createdb" -h 127.0.0.1 -U sadafm sadafm
fi
redis-server --bind 127.0.0.1 --port 6379 --protected-mode yes --save "" --appendonly no --dir /tmp/sadafm-native-redis --daemonize yes
redis-cli -h 127.0.0.1 ping | grep -qx PONG
echo "Starting isolated optimized native application (no production data)"
exec /home/app/application
