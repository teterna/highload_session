package com.evcharge.notification.service;

import java.util.List;
import java.util.Map;

import com.evcharge.common.BookingEvent;
import com.evcharge.common.EventTypes;
import com.evcharge.common.ProcessedEvents;
import com.evcharge.common.StationAlert;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Creates notifications for users (the e-mail / push sending is only simulated with a log line). */
@Service
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final JdbcTemplate jdbc;

    public NotificationService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public void onBookingEvent(BookingEvent event) {
        String message;
        if (EventTypes.BOOKING_CONFIRMED.equals(event.type())) {
            message = "Your booking of " + event.connectorId() + " at " + event.slotStart() + " is confirmed.";
        } else if (EventTypes.BOOKING_CANCELLED.equals(event.type())) {
            message = "Your booking of " + event.connectorId() + " at " + event.slotStart()
                    + " was cancelled (" + event.reason() + ").";
        } else {
            return; // BOOKING_REQUESTED and REFUND_REQUESTED are not for the user
        }
        save(event.eventId(), event.userId(), event.type(), message);
    }

    @Transactional
    public void onStationAlert(StationAlert alert) {
        save(alert.eventId(), "operator", "STATION_ALERT",
                "Connector " + alert.connectorId() + " reports a fault: " + alert.message());
    }

    private void save(String eventId, String userId, String type, String message) {
        if (!ProcessedEvents.firstTime(jdbc, eventId)) {
            log.info("Duplicate event {} ignored", eventId);
            return;
        }
        jdbc.update("INSERT INTO notifications (user_id, type, message, event_id) VALUES (?, ?, ?, ?)",
                userId, type, message, eventId);
        log.info("NOTIFY {}: {}", userId, message); // here a real system would send an e-mail or a push
    }

    public List<Map<String, Object>> latest(String userId) {
        if (userId == null) {
            return jdbc.queryForList("SELECT * FROM notifications ORDER BY id DESC LIMIT 50");
        }
        return jdbc.queryForList("SELECT * FROM notifications WHERE user_id = ? ORDER BY id DESC LIMIT 50", userId);
    }
}
