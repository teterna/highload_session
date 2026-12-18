package com.evcharge.common;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Event about a booking. It is sent as JSON.
 * The same class is used for booking-events and payment-events, the field "type" tells what happened.
 *
 * eventId is unique for every event: consumers use it to ignore duplicates (idempotency).
 */
public record BookingEvent(
        String eventId,
        String type,
        String bookingId,
        String userId,
        String connectorId,
        String slotStart,
        BigDecimal amount,
        String reason) {

    public static BookingEvent create(String type, String bookingId, String userId, String connectorId,
                                      String slotStart, BigDecimal amount, String reason) {
        return new BookingEvent(UUID.randomUUID().toString(), type, bookingId, userId, connectorId,
                slotStart, amount, reason);
    }

    /** New event (new eventId) about the same booking, for example the answer to this event. */
    public BookingEvent next(String newType, String newReason) {
        return create(newType, bookingId, userId, connectorId, slotStart, amount, newReason);
    }
}
