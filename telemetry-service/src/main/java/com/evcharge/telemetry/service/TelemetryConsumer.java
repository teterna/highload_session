package com.evcharge.telemetry.service;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import com.evcharge.common.OutboxRepository;
import com.evcharge.common.StationAlert;
import com.evcharge.common.Topics;
import com.evcharge.common.avro.TelemetryReading;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.core.log.LogAccessor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.serializer.SerializationUtils;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class TelemetryConsumer {

    private static final LogAccessor LOG = new LogAccessor(TelemetryConsumer.class);

    private final JdbcTemplate jdbc;
    private final OutboxRepository outbox;

    public TelemetryConsumer(JdbcTemplate jdbc, OutboxRepository outbox) {
        this.jdbc = jdbc;
        this.outbox = outbox;
    }

    @KafkaListener(topics = Topics.TELEMETRY, concurrency = "3")
    @Transactional
    public void onBatch(List<ConsumerRecord<String, TelemetryReading>> records) {
        Map<Integer, List<ConsumerRecord<String, TelemetryReading>>> partitions = new TreeMap<>();
        for (var record : records) {
            partitions.computeIfAbsent(record.partition(), key -> new ArrayList<>()).add(record);
        }
        partitions.forEach(this::savePartition);
    }

    private void savePartition(int partition, List<ConsumerRecord<String, TelemetryReading>> records) {
        jdbc.update("INSERT INTO telemetry_offsets VALUES (?, -1) ON CONFLICT DO NOTHING", partition);
        long savedOffset = jdbc.queryForObject(
                "SELECT last_offset FROM telemetry_offsets WHERE partition_id = ? FOR UPDATE",
                Long.class, partition);

        var fresh = records.stream().filter(record -> record.offset() > savedOffset).toList();
        if (fresh.isEmpty()) {
            return;
        }

        Map<String, String> states = new HashMap<>();
        jdbc.query("SELECT connector_id, status FROM connector_state WHERE partition_id = ?",
                rs -> { states.put(rs.getString(1), rs.getString(2)); }, partition);
        Map<String, String> changed = new HashMap<>();
        List<TelemetryReading> readings = new ArrayList<>();

        for (var record : fresh) {
            TelemetryReading reading = record.value();
            if (reading == null) {
                saveInvalid(record);
                continue;
            }

            readings.add(reading);
            String connector = reading.getConnectorId();
            String status = reading.getStatus();
            String previous = states.put(connector, status);
            if (!status.equals(previous)) {
                changed.put(connector, status);
                if ("FAULT".equals(status)) {
                    var alert = new StationAlert(UUID.randomUUID().toString(), reading.getStationId(),
                            connector, "connector stopped working", reading.getTimestamp());
                    outbox.add(Topics.STATION_ALERTS, connector, alert);
                }
            }
        }

        if (!readings.isEmpty()) {
            insertReadings(readings);
        }
        if (!changed.isEmpty()) {
            jdbc.batchUpdate("""
                    INSERT INTO connector_state (partition_id, connector_id, status) VALUES (?, ?, ?)
                    ON CONFLICT (partition_id, connector_id) DO UPDATE SET status = EXCLUDED.status
                    """, changed.entrySet(), changed.size(), (ps, state) -> {
                ps.setInt(1, partition);
                ps.setString(2, state.getKey());
                ps.setString(3, state.getValue());
            });
        }
        jdbc.update("UPDATE telemetry_offsets SET last_offset = ? WHERE partition_id = ?",
                fresh.getLast().offset(), partition);
    }

    private void insertReadings(List<TelemetryReading> readings) {
        jdbc.batchUpdate("""
                INSERT INTO telemetry_readings (station_id, connector_id, status, power_kw, soc_percent, ts)
                VALUES (?, ?, ?, ?, ?, ?)
                """, readings, readings.size(), (ps, r) -> {
            ps.setString(1, r.getStationId());
            ps.setString(2, r.getConnectorId());
            ps.setString(3, r.getStatus());
            ps.setDouble(4, r.getPowerKw());
            ps.setInt(5, r.getSocPercent());
            ps.setObject(6, LocalDateTime.ofInstant(Instant.ofEpochMilli(r.getTimestamp()), ZoneOffset.UTC));
        });
    }

    private void saveInvalid(ConsumerRecord<String, TelemetryReading> record) {
        var error = SerializationUtils.getExceptionFromHeader(
                record, SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER, LOG);
        String bytes = error == null ? "" : Base64.getEncoder().encodeToString(error.getData());
        String key = record.partition() + ":" + record.offset();
        outbox.add(Topics.TELEMETRY + ".DLQ", key, Map.of(
                "partition", record.partition(), "offset", record.offset(), "payloadBase64", bytes));
    }
}
