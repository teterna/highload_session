# EV Charging Platform

Data-intensive application for booking electric vehicle charging slots and analysing the telemetry of the chargers.
Final exam project: *Data-Intensive Application Development* (Java 21+/Spring Boot, PostgreSQL, Kafka).

## What it does
1. A user books a 30 minute slot on a charging connector (`POST /api/bookings`).
2. The booking goes through a **Saga**: `PENDING` -> payment -> `CONFIRMED` or `CANCELLED`.
3. Chargers send telemetry (power, battery level, status) to Kafka. It is stored in PostgreSQL and analysed with SQL.
4. Users and operators get notifications (booking confirmed / cancelled, connector fault).

## Architecture (short)

![EV Charging Platform architecture showing booking, payments, telemetry, and PostgreSQL replication](docs/architecture.png)

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the detailed event flows and design decisions.

| Component | Port | Role |
|---|---|---|
| booking-service | 8080 | stations, bookings, Saga, outbox, replica reads for catalog and availability |
| payment-service | 8082 | fake payment provider, answers with events |
| notification-service | 8083 | notifications, dead letter queue |
| telemetry-service | 8084 | consumes Avro telemetry, deduplicates by offset, daily partitions, SQL analytics |
| charger-simulator | - | generates telemetry of 80 connectors |
| PostgreSQL primary / replica | 55432 / 55433 | one database per service, streaming replication |
| Kafka (3 brokers, KRaft) | 29092, 29192, 29292 | event bus |
| Schema Registry | 8081 | Avro schemas |

## Run
Requirements: Docker with Compose, JDK 21+, Maven. The demo tests and load script use Python 3.

```bash
docker compose up -d
docker compose wait kafka-init
PAYMENT_FAIL_RATE=0 scripts/run-all.sh
```

Swagger UI: http://localhost:8080/swagger-ui.html (booking), 8082 (payment), 8083 (notification), 8084 (telemetry).
Optional Kafka web UI: `docker compose --profile ui up -d kafka-ui` -> http://localhost:8090

Stop with `scripts/stop-all.sh` and `docker compose down`. PostgreSQL and Kafka named volumes are preserved.

For an existing PostgreSQL volume, run `scripts/upgrade-db.sh` with PostgreSQL running and the Java services stopped before starting the updated apps. A clean database gets the new tables and indexes automatically. The Kafka volumes start empty on first adoption. If you need the old Kafka data, migrate or drain the old cluster before replacing it. Keep the telemetry topic and database checkpoint state together when backing up or resetting the demo.

Demo scenarios step by step: [docs/DEMO.md](docs/DEMO.md).
Load test and measured results: [docs/LOAD_TEST.md](docs/LOAD_TEST.md).

## Project structure
```
common/               events (BookingEvent), Avro schema, outbox, idempotency helper, DLQ error handler
booking-service/      controller -> service -> repository (JdbcTemplate, plain SQL)
payment-service/
notification-service/
telemetry-service/
charger-simulator/
infra/sql/            database schemas (tables, partitions, indexes, seed data)
infra/postgres/       replica setup (pg_basebackup)
infra/kafka/          topic creation
docker-compose.yml
scripts/              run-all, stop-all, demo-race
docs/                 architecture, demo, load test results
```
