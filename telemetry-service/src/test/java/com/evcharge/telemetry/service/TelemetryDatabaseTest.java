package com.evcharge.telemetry.service;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.evcharge.common.OutboxPublisher;
import com.evcharge.common.OutboxRepository;
import com.evcharge.common.avro.TelemetryReading;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.support.TransactionTemplate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@EnabledIfEnvironmentVariable(named = "EV_TEST_DB_URL", matches = ".+")
class TelemetryDatabaseTest {

    private final String schema = "test_" + UUID.randomUUID().toString().replace("-", "");
    private JdbcTemplate admin;
    private JdbcTemplate jdbc;
    private TransactionTemplate tx;
    private OutboxRepository outbox;
    private TelemetryConsumer consumer;

    @BeforeEach
    void createSchema() throws Exception {
        String url = System.getenv("EV_TEST_DB_URL");
        String user = System.getenv().getOrDefault("EV_TEST_DB_USER", "ev");
        String password = System.getenv().getOrDefault("EV_TEST_DB_PASSWORD", "ev");
        admin = new JdbcTemplate(new DriverManagerDataSource(url, user, password));
        admin.execute("CREATE SCHEMA " + schema);

        var source = new DriverManagerDataSource(url + (url.contains("?") ? "&" : "?")
                + "currentSchema=" + schema, user, password);
        jdbc = new JdbcTemplate(source);
        for (String file : List.of("telemetry.sql", "telemetry-ingest.sql", "outbox-index.sql")) {
            jdbc.execute(Files.readString(Path.of("..", "infra", "sql", file)));
        }
        tx = new TransactionTemplate(new DataSourceTransactionManager(source));
        outbox = new OutboxRepository(jdbc);
        consumer = new TelemetryConsumer(jdbc, outbox);
    }

    @AfterEach
    void dropSchema() {
        if (admin != null) {
            admin.execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
        }
    }

    @Test
    void replayDoesNotDuplicateReadingsOrFaultAlerts() {
        var first = List.of(reading(1, "AVAILABLE"), reading(2, "FAULT"));
        ingest(first);
        ingest(first);
        consumer = new TelemetryConsumer(jdbc, outbox);
        ingest(List.of(reading(3, "FAULT"), reading(4, "AVAILABLE"), reading(5, "FAULT")));

        assertEquals(5, count("telemetry_readings"));
        assertEquals(2, count("outbox"));
        assertEquals(5L, jdbc.queryForObject("SELECT last_offset FROM telemetry_offsets", Long.class));
    }

    @Test
    void rollbackAllowsTheSameBatchToBeRetried() {
        var batch = List.of(reading(1, "FAULT"));
        assertThrows(IllegalStateException.class, () -> tx.executeWithoutResult(result -> {
            consumer.onBatch(batch);
            throw new IllegalStateException("rollback");
        }));

        assertEquals(0, count("telemetry_offsets"));
        assertEquals(0, count("connector_state"));
        assertEquals(0, count("telemetry_readings"));
        assertEquals(0, count("outbox"));
        ingest(batch);
        assertEquals(1, count("telemetry_readings"));
        assertEquals(1, count("outbox"));
    }

    @Test
    void invalidPayloadGoesToDlqAndNextReadingIsSaved() {
        ingest(List.of(new ConsumerRecord<>("telemetry", 0, 1, "S001", null), reading(2, "AVAILABLE")));

        assertEquals(1, count("telemetry_readings"));
        assertEquals("telemetry.DLQ", jdbc.queryForObject("SELECT topic FROM outbox", String.class));
        assertEquals(2L, jdbc.queryForObject("SELECT last_offset FROM telemetry_offsets", Long.class));
    }

    @Test
    void outboxRetriesFailedSendsAndKeepsKeyOrderAcrossPublishers() {
        List<String> sent = new ArrayList<>();
        var producer = new KafkaTemplate<String, String>(new DefaultKafkaProducerFactory<>(Map.of())) {
            @Override
            public CompletableFuture<SendResult<String, String>> send(String topic, String key, String payload) {
                sent.add(payload);
                if (sent.size() == 1) {
                    return CompletableFuture.failedFuture(new IllegalStateException("broker unavailable"));
                }
                return CompletableFuture.completedFuture(null);
            }
        };
        var publisher = new OutboxPublisher(jdbc, producer);
        outbox.add("station-alerts", "S001-C1", 1);
        outbox.add("station-alerts", "S001-C1", 2);

        tx.executeWithoutResult(result -> publisher.publishPending());
        assertEquals(0, jdbc.queryForObject("SELECT count(*) FROM outbox WHERE sent_at IS NOT NULL", Integer.class));

        tx.executeWithoutResult(result -> publisher.publishPending());
        tx.executeWithoutResult(result -> publisher.publishPending());
        assertEquals(List.of("1", "1", "2"), sent);
        assertEquals(2, jdbc.queryForObject("SELECT count(*) FROM outbox WHERE sent_at IS NOT NULL", Integer.class));

        outbox.add("station-alerts", "S001-C1", 3);
        outbox.add("station-alerts", "S001-C1", 4);
        outbox.add("station-alerts", "S002-C1", 5);
        var secondPublisher = new OutboxPublisher(jdbc, producer);

        tx.executeWithoutResult(result -> {
            jdbc.queryForObject("SELECT id FROM outbox WHERE sent_at IS NULL ORDER BY id LIMIT 1 FOR UPDATE", Long.class);
            CompletableFuture.runAsync(() -> tx.executeWithoutResult(other -> secondPublisher.publishPending()))
                    .orTimeout(5, TimeUnit.SECONDS).join();
        });
        assertEquals(List.of("1", "1", "2", "5"), sent);
    }

    private void ingest(List<ConsumerRecord<String, TelemetryReading>> records) {
        tx.executeWithoutResult(result -> consumer.onBatch(records));
    }

    private int count(String table) {
        return jdbc.queryForObject("SELECT count(*) FROM " + table, Integer.class);
    }

    private static ConsumerRecord<String, TelemetryReading> reading(long offset, String status) {
        var value = new TelemetryReading("S001", "S001-C1", status, 0.0, 0, Instant.now().toEpochMilli());
        return new ConsumerRecord<>("telemetry", 0, offset, "S001", value);
    }
}
