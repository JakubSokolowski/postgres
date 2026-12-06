#!/bin/sh
set -eu
PGDATA="${PGDATA:-/var/lib/postgresql/data}"
if [ -f "$PGDATA/postmaster.pid" ]; then
  rm -f "$PGDATA/postmaster.pid"
fi
exec /usr/local/bin/docker-entrypoint.sh "$@"
