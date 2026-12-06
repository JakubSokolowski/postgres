#!/bin/sh
set -eu
cat >> "$PGDATA/pg_hba.conf" <<'EOF'
host replication all 0.0.0.0/0 trust
host all all 0.0.0.0/0 trust
EOF
