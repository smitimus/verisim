#!/bin/bash
# Create the grocery database and initialize its schema.
#
# Runs automatically on first postgres start. The postgres entrypoint makes ONE
# lexicographic pass over the TOP LEVEL of /docker-entrypoint-initdb.d; it runs
# each *.sh, and applies each top-level *.sql to $POSTGRES_DB. It cannot know a
# .sql belongs to a different database — so grocery's schema lives in ./grocery/,
# a subdirectory the entrypoint reports as "ignoring", and this script is the
# only thing that applies it, to the database it names.
#
# Do not move it back to the top level (t_66c4819b): the entrypoint would then
# also apply it to $POSTGRES_DB (= gas_station), where init.sql runs next and
# aborts on the first `CREATE TABLE hr.locations` — "relation already exists".
# With ON_ERROR_STOP and `restart: always` the container then restarts onto a
# non-empty data dir, prints "Skipping initialization", and the volume stays
# permanently wrong while /health still says healthy.
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -c "CREATE DATABASE grocery;"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname grocery \
    -f /docker-entrypoint-initdb.d/grocery/03_grocery_schema.sql

echo "Grocery database initialized."
