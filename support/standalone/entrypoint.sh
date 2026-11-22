#!/bin/bash
set -e

PG_DATA=/var/lib/postgresql/data
PG_BIN=/usr/lib/postgresql/18/bin
PG_CTL="$PG_BIN/pg_ctl"
PSQL="$PG_BIN/psql"
INITDB="$PG_BIN/initdb"
MIGRATIONS_DIR=/app/migrations
SCHEMAS="hr,support,voice,chat,survey,training,control"

POSTGRES_USER=${POSTGRES_USER:-verisim}
POSTGRES_PASSWORD=${POSTGRES_PASSWORD:-verisim}
POSTGRES_DB=${POSTGRES_DB:-support}

start_pg() {   # $1 = log file
    su -s /bin/bash postgres -c "$PG_CTL start -D $PG_DATA -w -l $1"
}
stop_pg() {
    su -s /bin/bash postgres -c "$PG_CTL stop -D $PG_DATA -m fast"
}

chown -R postgres:postgres "$PG_DATA"

# ── First run: initialize PostgreSQL data directory ──────────────────────────
FIRST_RUN=0
if [ ! -f "$PG_DATA/PG_VERSION" ]; then
    FIRST_RUN=1
    echo "[entrypoint] First run — initializing PostgreSQL..."
    su -s /bin/bash postgres -c \
        "$INITDB -D $PG_DATA --encoding=UTF8 --locale=C.UTF-8 --auth=trust"

    # Allow local connections without password during setup
    echo "host all all 127.0.0.1/32 trust" >> "$PG_DATA/pg_hba.conf"
fi

# ── Schema migrations: applied on EVERY boot, as postgres ────────────────────
#
# `schema.sql` is applied only on a first run (below, and the generator's
# `bootstrap_database` gates on `control.generator_state`), so there was no path
# for the other kind of schema change — a new column, a dropped NOT NULL — to
# reach an EXISTING data dir: a fresh volume got the change and every running one
# silently did not, until the route that reads it answered HTTP 500.
#
# `/app/migrations/*.sql` is that path: idempotent files, applied as `postgres`
# (the owner of every relation created here), every boot, in name order, with
# ON_ERROR_STOP so a half-applied schema cannot look healthy. It fails the boot
# rather than serving on a schema this image cannot write — the same call
# grocery's entrypoint makes since t_66647bbd.
echo "[entrypoint] Starting PostgreSQL for schema setup / migrations..."
if ! start_pg /tmp/pg_setup.log; then
    echo "[entrypoint] PostgreSQL did not start for setup — see /tmp/pg_setup.log" >&2
    tail -n 40 /tmp/pg_setup.log >&2 || true
    exit 1
fi

if [ "$FIRST_RUN" = "1" ]; then
    echo "[entrypoint] Creating $POSTGRES_USER role and $POSTGRES_DB database..."
    su -s /bin/bash postgres -c \
        "$PSQL -c \"CREATE ROLE $POSTGRES_USER WITH LOGIN PASSWORD '$POSTGRES_PASSWORD';\""
    su -s /bin/bash postgres -c \
        "$PSQL -c \"CREATE DATABASE $POSTGRES_DB OWNER $POSTGRES_USER;\""

    echo "[entrypoint] Applying schema..."
    su -s /bin/bash postgres -c \
        "$PSQL -v ON_ERROR_STOP=1 -d $POSTGRES_DB -f /app/generator/schema.sql"
fi

shopt -s nullglob
migrations=("$MIGRATIONS_DIR"/*.sql)
if [ "${#migrations[@]}" -eq 0 ]; then
    echo "[entrypoint] No migrations found in $MIGRATIONS_DIR"
fi
for migration in "${migrations[@]}"; do
    echo "[entrypoint] Applying migration $(basename "$migration")"
    su -s /bin/bash postgres -c \
        "$PSQL -v ON_ERROR_STOP=1 -d $POSTGRES_DB -f $migration"
done

# Grant all on each schema. EVERY boot, not just the first: it is idempotent, and
# it is what gives a schema an image upgrade just added the same privileges a
# fresh bootstrap would have given it.
for schema in ${SCHEMAS//,/ }; do
    su -s /bin/bash postgres -c \
        "$PSQL -d $POSTGRES_DB -c \"GRANT ALL ON SCHEMA $schema TO $POSTGRES_USER;\""
    su -s /bin/bash postgres -c \
        "$PSQL -d $POSTGRES_DB -c \"GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA $schema TO $POSTGRES_USER;\""
    su -s /bin/bash postgres -c \
        "$PSQL -d $POSTGRES_DB -c \"GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA $schema TO $POSTGRES_USER;\""
    su -s /bin/bash postgres -c \
        "$PSQL -d $POSTGRES_DB -c \"ALTER DEFAULT PRIVILEGES IN SCHEMA $schema GRANT ALL ON TABLES TO $POSTGRES_USER;\""
    su -s /bin/bash postgres -c \
        "$PSQL -d $POSTGRES_DB -c \"ALTER DEFAULT PRIVILEGES IN SCHEMA $schema GRANT ALL ON SEQUENCES TO $POSTGRES_USER;\""
done

# Stop the setup server — supervisord will start it properly
stop_pg
echo "[entrypoint] PostgreSQL setup complete (first_run=$FIRST_RUN, ${#migrations[@]} migration(s))."

# ── PostgreSQL: ensure external connections are allowed ──────────────────────
if ! grep -q "0.0.0.0/0" "$PG_DATA/pg_hba.conf" 2>/dev/null; then
    echo "host all all 0.0.0.0/0 md5" >> "$PG_DATA/pg_hba.conf"
fi

# ── Config: seed default if nothing is mounted ───────────────────────────────
if [ ! -f /config/config.yaml ]; then
    echo "[entrypoint] No config mounted — using defaults."
    cp /app/config.yaml /config/config.yaml
fi

# ── Log directory ────────────────────────────────────────────────────────────
mkdir -p /var/log/supervisor
chown -R postgres:postgres /var/lib/postgresql/data

# ── Hand off to supervisord ──────────────────────────────────────────────────
echo "[entrypoint] Starting supervisord (postgres + generator + api + ui)..."
exec supervisord -c /etc/supervisor/conf.d/supervisord.conf
