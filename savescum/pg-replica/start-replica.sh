#!/bin/sh
set -eu
PGDATA="${PGDATA:-/var/lib/postgresql/data/pgdata}"
mkdir -p "$PGDATA" /var/run/postgresql
chown -R postgres:postgres "$PGDATA" /var/run/postgresql
chmod 700 "$PGDATA"

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  echo "[pg2] waiting for pg1..."
  until su-exec postgres pg_isready -h pg1 -p 5432 -U postgres >/dev/null 2>&1; do
    sleep 0.2
  done
  rm -rf "${PGDATA:?}"/*
  echo "[pg2] running pg_basebackup from pg1..."
  su-exec postgres pg_basebackup \
    -h pg1 -p 5432 -U postgres \
    -D "$PGDATA" \
    -Fp -Xs -R \
    --checkpoint=fast
  cat >> "$PGDATA/postgresql.auto.conf" <<'EOF'
primary_conninfo = 'host=pg1 port=5432 user=postgres application_name=pg2 connect_timeout=2'
EOF
  chmod 700 "$PGDATA"
fi

if [ -f "$PGDATA/postmaster.pid" ]; then
  rm -f "$PGDATA/postmaster.pid"
fi

exec su-exec postgres postgres -D "$PGDATA" "$@"
