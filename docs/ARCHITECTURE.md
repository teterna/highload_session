# Architecture

## Diagram

```mermaid
flowchart LR
    user([User / Swagger]) -->|REST| booking[booking-service :8080]

    subgraph PG[PostgreSQL]
        primary[(Primary<br/>booking_db, payment_db,<br/>telemetry_db, notification_db)]
        replica[(Replica<br/>read only)]
        primary -. "WAL streaming<br/>(async replication)" .-> replica
    end

    booking -->|"booking reads and writes<br/>+ outbox"| primary
    booking -->|"catalog and availability<br/>fallback to primary on connection error"| replica

    subgraph K["Kafka KRaft cluster (3 brokers, RF=3, min ISR=2)"]
        t1[[booking-events]]
        t2[[payment-events]]
        t3[[station-alerts]]
        t4[[telemetry<br/>Avro]]
        dlq[[*.DLQ]]
    end

    booking -- "BOOKING_REQUESTED<br/>CONFIRMED / CANCELLED<br/>REFUND_REQUESTED (JSON)" --> t1
    t1 --> payment[payment-service :8082]
    payment -- "PAYMENT_SUCCEEDED / FAILED (JSON)" --> t2
    t2 --> booking
    payment --> primary

    t1 --> notif[notification-service :8083]
    t3 --> notif
    notif --> primary
    notif -. "retries exhausted" .-> dlq

    sim[charger-simulator] -- "Avro, key = stationId" --> t4
    sim -. "schema" .-> reg[Schema Registry :8081]
    t4 --> tel[telemetry-service :8084]
    tel -. "schema" .-> reg
    tel -->|"batched readings, state,<br/>offset and outbox in one TX"| primary
    tel -- "FAULT alert (outbox, JSON)" --> t3
    tel -. "invalid Avro (outbox)" .-> dlq
```

## Data flow of a booking (Saga, choreography)

```
User      booking-service            Kafka              payment-service
 | POST /bookings |                      |                      |
 |--------------->| TX: lock connector,  |                      |
 |                |  insert PENDING,     |                      |
 |                |  insert outbox row   |                      |
 |<--201 PENDING--|                      |                      |
 |                | OutboxPublisher ---->| BOOKING_REQUESTED -->| TX: payment + outbox
 |                |                      |<-- PAYMENT_SUCCEEDED-|   (or PAYMENT_FAILED)
 |                | TX: CONFIRMED        |                      |
 |                |  (or CANCELLED)      |                      |
 |                |  + outbox event ---->| BOOKING_CONFIRMED -->  notification-service
```
No answer within 60 s -> `BookingTimeoutJob` cancels the booking. A late payment is refunded (`REFUND_REQUESTED`).

Each outbox publisher uses `FOR UPDATE SKIP LOCKED` and selects only the first unsent row for each topic and key. Different instances can work on different keys. Rows are marked sent after Kafka acknowledges the batch. Re-delivery can happen if the database update fails after publishing, so consumers deduplicate by event ID.

Telemetry consumers track a committed PostgreSQL offset for each partition. They save the new readings, connector state, alert outbox rows and the offset in one transaction. A replay skips offsets already stored. The simulator uses a stable station key and the demo keeps the telemetry partition count fixed.

## Technology choices

| Decision | Why |
|---|---|
| **PostgreSQL** | Bookings need ACID transactions, locks and unique constraints. Also has partitioning, JSONB, window functions and streaming replication, so one database shows many course topics. |
| **Database per service** | Each service owns its tables. The demo hosts all databases on one PostgreSQL primary, so write capacity and primary downtime are shared. |
| **Kafka (KRaft, 3 brokers)** | Durable replicated log, ordering per key, consumer groups, replay. KRaft uses the Raft consensus algorithm for metadata, no ZooKeeper. |
| **Transactional Outbox** | Writing to the database and to Kafka cannot be one transaction (dual write problem). The event is saved in the same DB transaction and sent later. |
| **Saga instead of 2PC** | Distributed transactions across services are slow and fragile; a saga uses local transactions and compensation. |
| **Avro + Schema Registry for telemetry** | Many small messages: binary format is smaller than JSON, schema is checked and can evolve. |
| **JSON for booking events** | Low volume, human readable in logs, easy to debug in the demo. |
| **JdbcTemplate (plain SQL)** | Every query and lock is visible in the code. |

## Where each course topic is implemented

| Topic | Where |
|---|---|
| Foundations (reliability, scalability, maintainability) | separate services, replicas, retries, DLQ, idempotency, load with the simulator |
| Data models and query languages | relational model + JSONB (`connectors.specs`), SQL: JOIN, GROUP BY, `DISTINCT ON`, window function `RANK()` (`AnalyticsController`) |
| Storage and retrieval | B-tree indexes, BRIN index on `ts`, partial unique index, `EXPLAIN ANALYZE` endpoint, WAL, Kafka append-only log |
| Encoding | JSON (REST, booking events), Avro + Schema Registry (telemetry) |
| Replication | PostgreSQL streaming replica (reads), Kafka replication factor 3 |
| Partitioning | PostgreSQL RANGE partitions (`bookings` by month, `telemetry_readings` by day), Kafka topic partitions with keys |
| Transactions | `@Transactional`, `SELECT ... FOR UPDATE`, unique index, Saga, Outbox |
| Distributed systems | timeouts, retries, duplicates, partial failures, read-your-writes problem |
| Consistency and consensus | eventual consistency between services, replica lag, KRaft (Raft) leader election |
| Event-driven architecture | Kafka topics, consumer groups, DLQ, idempotent consumers, at-least-once delivery |

Kafka data and KRaft metadata live on three named Docker volumes. PostgreSQL replication is asynchronous and promotion is manual. The local load run is recorded in [LOAD_TEST.md](LOAD_TEST.md).
