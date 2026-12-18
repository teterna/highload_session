package com.evcharge.common;

import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Transactional Outbox, part 1: instead of sending to Kafka directly we INSERT the event
 * into the "outbox" table. Call it inside the same transaction as the business change,
 * then either both are saved or none of them.
 * Part 2 is OutboxPublisher, which sends the saved rows to Kafka.
 */
public class OutboxRepository {

    private final JdbcTemplate jdbc;

    public OutboxRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void add(String topic, String key, Object event) {
        jdbc.update("INSERT INTO outbox (topic, msg_key, payload) VALUES (?, ?, ?)",
                topic, key, Json.toJson(event));
    }
}
