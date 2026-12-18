-- booking_db: stations catalog + bookings (partitioned) + outbox

CREATE TABLE stations (
    id    TEXT PRIMARY KEY,
    name  TEXT NOT NULL,
    city  TEXT NOT NULL,
    lat   DOUBLE PRECISION,
    lon   DOUBLE PRECISION
);

CREATE TABLE connectors (
    id             TEXT PRIMARY KEY,                    -- for example S001-C1
    station_id     TEXT NOT NULL REFERENCES stations(id),
    connector_type TEXT NOT NULL,                       -- CCS, CHAdeMO, Type2
    max_power_kw   INT  NOT NULL,
    price_per_slot NUMERIC(10,2) NOT NULL,              -- price of one 30 minute slot
    status         TEXT NOT NULL DEFAULT 'ACTIVE',      -- ACTIVE / OUT_OF_ORDER
    specs          JSONB                                -- flexible extra attributes (document model)
);
CREATE INDEX idx_connectors_station ON connectors(station_id);

-- Bookings are partitioned by month of the slot (RANGE partitioning).
-- A primary key / unique index on a partitioned table must contain the partition key.
CREATE TABLE bookings (
    id           UUID      NOT NULL,
    user_id      TEXT      NOT NULL,
    connector_id TEXT      NOT NULL REFERENCES connectors(id),
    slot_start   TIMESTAMP NOT NULL,
    slot_end     TIMESTAMP NOT NULL,
    amount       NUMERIC(10,2) NOT NULL,
    status       TEXT      NOT NULL,                    -- PENDING / CONFIRMED / CANCELLED
    created_at   TIMESTAMP NOT NULL DEFAULT LOCALTIMESTAMP,
    updated_at   TIMESTAMP NOT NULL DEFAULT LOCALTIMESTAMP,
    PRIMARY KEY (id, slot_start)
) PARTITION BY RANGE (slot_start);

-- Current month and the next twelve months.
DO $$
DECLARE m DATE := date_trunc('month', CURRENT_DATE)::date;
BEGIN
    FOR i IN 0..12 LOOP
        EXECUTE format(
            'CREATE TABLE bookings_%s PARTITION OF bookings FOR VALUES FROM (%L) TO (%L)',
            to_char(m, 'YYYY_MM'), m, (m + INTERVAL '1 month')::date);
        m := (m + INTERVAL '1 month')::date;
    END LOOP;
END $$;
CREATE TABLE bookings_default PARTITION OF bookings DEFAULT;

-- The last line of defence against double booking:
-- the same connector cannot have two active bookings for the same slot.
-- (partial unique index: cancelled bookings do not block the slot)
CREATE UNIQUE INDEX uq_active_slot ON bookings (connector_id, slot_start)
    WHERE status IN ('PENDING', 'CONFIRMED');
CREATE INDEX idx_bookings_id   ON bookings (id);
CREATE INDEX idx_bookings_user ON bookings (user_id);
CREATE INDEX idx_bookings_pending ON bookings (created_at) WHERE status = 'PENDING';

-- Transactional outbox: events are written in the same transaction as the business data
CREATE TABLE outbox (
    id         BIGSERIAL PRIMARY KEY,
    topic      TEXT NOT NULL,
    msg_key    TEXT NOT NULL,
    payload    TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT LOCALTIMESTAMP,
    sent_at    TIMESTAMP
);
CREATE INDEX idx_outbox_unsent ON outbox (id) WHERE sent_at IS NULL;

-- Idempotent consumer: ids of the events we have already handled
CREATE TABLE processed_events (
    event_id     TEXT PRIMARY KEY,
    processed_at TIMESTAMP NOT NULL DEFAULT LOCALTIMESTAMP
);

-- ---------- seed data: 5 stations x 4 connectors ----------
INSERT INTO stations (id, name, city, lat, lon) VALUES
 ('S001', 'Central Plaza',   'Almaty',    43.2380, 76.9450),
 ('S002', 'Airport Parking', 'Almaty',    43.3521, 77.0405),
 ('S003', 'Expo Center',     'Astana',    51.0900, 71.4180),
 ('S004', 'City Mall',       'Shymkent',  42.3417, 69.5901),
 ('S005', 'Business Park',   'Karaganda', 49.8047, 73.1094);

INSERT INTO connectors (id, station_id, connector_type, max_power_kw, price_per_slot, specs)
SELECT s.id || '-' || c.suffix, s.id, c.ctype, c.kw, c.price,
       jsonb_build_object('cable_m', c.cable, 'liquid_cooled', c.kw >= 150)
FROM stations s
CROSS JOIN (VALUES ('C1', 'CCS',     150, 12.00, 5),
                   ('C2', 'CCS',      50,  6.00, 4),
                   ('C3', 'Type2',    22,  3.00, 4),
                   ('C4', 'CHAdeMO',  50,  6.00, 3)) AS c(suffix, ctype, kw, price, cable);
