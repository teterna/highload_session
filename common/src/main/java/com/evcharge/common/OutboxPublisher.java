package com.evcharge.common;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.annotation.Transactional;

/**
 * Transactional Outbox, part 2: take the earliest unsent row for each topic and key,
 * send them to Kafka and mark them as sent.
 *
 * If the service crashes after sending but before the UPDATE, the row is sent again,
 * so delivery is "at least once". Consumers must ignore duplicates (see ProcessedEvents).
 */
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final JdbcTemplate jdbc;
    private final KafkaTemplate<String, String> kafka;

    public OutboxPublisher(JdbcTemplate jdbc, KafkaTemplate<String, String> kafka) {
        this.jdbc = jdbc;
        this.kafka = kafka;
    }

    @Scheduled(fixedDelay = 200)
    @Transactional
    public void publishPending() {
        List<Pending> rows = jdbc.query("""
                SELECT id, topic, msg_key, payload FROM outbox o
                WHERE sent_at IS NULL AND NOT EXISTS (
                    SELECT 1 FROM outbox older
                    WHERE older.sent_at IS NULL AND older.topic = o.topic
                      AND older.msg_key = o.msg_key AND older.id < o.id
                )
                ORDER BY id LIMIT 100 FOR UPDATE OF o SKIP LOCKED
                """, (rs, index) -> new Pending(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4)));

        if (rows.isEmpty()) {
            return;
        }
        try {
            CompletableFuture<?>[] sends = rows.stream()
                    .map(row -> kafka.send(row.topic(), row.key(), row.payload()))
                    .toArray(CompletableFuture<?>[]::new);
            CompletableFuture.allOf(sends).get(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        } catch (Exception e) {
            log.warn("Cannot send outbox batch to Kafka, will retry: {}", e.toString());
            return;
        }
        jdbc.batchUpdate("UPDATE outbox SET sent_at = LOCALTIMESTAMP WHERE id = ?",
                rows, rows.size(), (ps, row) -> ps.setLong(1, row.id()));
    }

    private record Pending(long id, String topic, String key, String payload) {}
}
