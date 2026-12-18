#!/bin/bash
set -e
cd "$(dirname "$0")/.."

docker compose exec -T pg-primary psql -v ON_ERROR_STOP=1 -U ev -d telemetry_db < infra/sql/telemetry-ingest.sql
for db in booking payment telemetry; do
  docker compose exec -T pg-primary psql -v ON_ERROR_STOP=1 -U ev -d "${db}_db" < infra/sql/outbox-index.sql
done
