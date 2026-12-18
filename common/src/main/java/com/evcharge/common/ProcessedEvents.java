package com.evcharge.common;

import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Idempotent consumer. Kafka can deliver the same message twice (at-least-once),
 * so before handling an event we try to save its id in the table processed_events.
 * If the id is already there, the event is a duplicate and we skip it.
 *
 * Call it in the same transaction as the business update.
 */
public final class ProcessedEvents {

    private ProcessedEvents() {
    }

    /** @return true if this is the first time we see the event, false if it is a duplicate */
    public static boolean firstTime(JdbcTemplate jdbc, String eventId) {
        int inserted = jdbc.update(
                "INSERT INTO processed_events (event_id) VALUES (?) ON CONFLICT DO NOTHING", eventId);
        return inserted == 1;
    }
}
