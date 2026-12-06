#!/bin/sh
set -eu
PGDATA="${PGDATA:-/var/lib/postgresql/data/pgdata}"
mkdir -p "$PGDATA"
chown -R postgres:postgres "$PGDATA"
chmod 700 "$PGDATA"
if [ -f "$PGDATA/postmaster.pid" ]; then
  rm -f "$PGDATA/postmaster.pid"
fi
exec /usr/local/bin/docker-entrypoint.sh "$@"
