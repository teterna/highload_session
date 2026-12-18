package com.evcharge.payment.service;

import java.util.Random;
import java.util.UUID;

import com.evcharge.common.BookingEvent;
import com.evcharge.common.EventTypes;
import com.evcharge.common.OutboxRepository;
import com.evcharge.common.ProcessedEvents;
import com.evcharge.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Fake payment provider: charges the user for a booking and answers with an event. */
@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final JdbcTemplate jdbc;
    private final OutboxRepository outbox;
    private final Random random = new Random();

    @Value("${payment.fail-rate}")
    private double failRate;

    public PaymentService(JdbcTemplate jdbc, OutboxRepository outbox) {
        this.jdbc = jdbc;
        this.outbox = outbox;
    }

    /** One transaction: mark event as processed + save payment + save answer event in the outbox. */
    @Transactional
    public void handle(BookingEvent event) {
        if (EventTypes.BOOKING_REQUESTED.equals(event.type())) {
            charge(event);
        } else if (EventTypes.REFUND_REQUESTED.equals(event.type())) {
            refund(event);
        }
        // other booking events (CONFIRMED, CANCELLED) do not interest us
    }

    private void charge(BookingEvent event) {
        if (!ProcessedEvents.firstTime(jdbc, event.eventId())) {
            log.info("Duplicate event {} ignored", event.eventId());
            return;
        }

        String failReason = decideFailure(event);
        String status = failReason == null ? "SUCCEEDED" : "FAILED";

        // booking_id is UNIQUE: a second payment for the same booking is impossible
        int inserted = jdbc.update(
                "INSERT INTO payments (id, booking_id, user_id, amount, status, reason) VALUES (?, ?, ?, ?, ?, ?) "
                        + "ON CONFLICT (booking_id) DO NOTHING",
                UUID.randomUUID(), UUID.fromString(event.bookingId()), event.userId(), event.amount(),
                status, failReason);
        if (inserted == 0) {
            log.info("Booking {} was already paid, nothing to do", event.bookingId());
            return;
        }

        String answerType = failReason == null ? EventTypes.PAYMENT_SUCCEEDED : EventTypes.PAYMENT_FAILED;
        outbox.add(Topics.PAYMENT_EVENTS, event.bookingId(), event.next(answerType, failReason));
        log.info("Payment {} for booking {} (user {}, amount {})", status, event.bookingId(),
                event.userId(), event.amount());
    }

    private void refund(BookingEvent event) {
        if (!ProcessedEvents.firstTime(jdbc, event.eventId())) {
            return;
        }
        int updated = jdbc.update(
                "UPDATE payments SET status = 'REFUNDED', reason = ? WHERE booking_id = ? AND status = 'SUCCEEDED'",
                event.reason(), UUID.fromString(event.bookingId()));
        log.info("Refund for booking {}: {}", event.bookingId(), updated == 1 ? "done" : "nothing to refund");
    }

    /** @return null if the payment is OK, otherwise the reason of the failure */
    private String decideFailure(BookingEvent event) {
        if (event.userId().startsWith("fail-")) {
            return "INSUFFICIENT_FUNDS";
        }
        if (random.nextDouble() < failRate) {
            return "CARD_DECLINED";
        }
        return null;
    }
}
