package com.evcharge.booking.model;

import java.time.LocalDateTime;

/** Body of POST /api/bookings. slotStart example: 2026-12-20T10:30:00 (slots are 30 minutes long) */
public record CreateBookingRequest(String userId, String connectorId, LocalDateTime slotStart) {
}
