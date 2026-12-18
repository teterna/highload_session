#!/bin/bash
# Starts a streaming replica of pg-primary.
# First start: copy the whole primary with pg_basebackup. Later starts: just run postgres.
set -e
DATA=/var/lib/postgresql/data

if [ ! -s "$DATA/PG_VERSION" ]; then
  echo "Replica: empty data dir, running pg_basebackup from pg-primary..."
  rm -rf "$DATA"/*
  PGPASSWORD=replpass pg_basebackup -h pg-primary -U replicator -D "$DATA" -Fp -Xs -R -P
  # -R creates standby.signal (= "I am a replica"); make sure the connection info has the password
  echo "primary_conninfo = 'host=pg-primary port=5432 user=replicator password=replpass'" >> "$DATA/postgresql.auto.conf"
  chmod 700 "$DATA"
fi

exec docker-entrypoint.sh postgres -c hot_standby=on
