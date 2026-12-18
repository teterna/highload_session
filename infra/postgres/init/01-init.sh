#!/bin/bash
# Runs once, when the primary container starts with an empty data directory.
set -e

# 1. role for streaming replication + one database per service
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" <<-EOSQL
  CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replpass';
  CREATE DATABASE booking_db;
  CREATE DATABASE payment_db;
  CREATE DATABASE telemetry_db;
  CREATE DATABASE notification_db;
EOSQL

# 2. allow the replica to connect for replication
echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"

# 3. create the tables of every service
for db in booking payment telemetry notification; do
  psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "${db}_db" -f "/sql/${db}.sql"
done

psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d telemetry_db -f /sql/telemetry-ingest.sql
for db in booking payment telemetry; do
  psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "${db}_db" -f /sql/outbox-index.sql
done
