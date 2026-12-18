-- telemetry_db: high volume time series, partitioned by day (RANGE on ts, UTC)

CREATE TABLE telemetry_readings (
    station_id   TEXT NOT NULL,
    connector_id TEXT NOT NULL,
    status       TEXT NOT NULL,              -- AVAILABLE / CHARGING / FAULT
    power_kw     DOUBLE PRECISION NOT NULL,
    soc_percent  INT  NOT NULL,              -- state of charge of the car battery
    ts           TIMESTAMP NOT NULL          -- UTC
) PARTITION BY RANGE (ts);

-- B-tree: "history of one connector"
CREATE INDEX idx_tel_connector_ts ON telemetry_readings (connector_id, ts DESC);
-- BRIN: tiny index for append-only data that is naturally ordered by time
CREATE INDEX idx_tel_ts_brin ON telemetry_readings USING BRIN (ts);

-- daily partitions are created by the telemetry-service (PartitionManager);
-- the default partition catches everything that has no partition yet
CREATE TABLE telemetry_default PARTITION OF telemetry_readings DEFAULT;
