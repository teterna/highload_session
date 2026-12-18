package com.evcharge.booking.model;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

public record Booking(
        UUID id,
        String userId,
        String connectorId,
        LocalDateTime slotStart,
        LocalDateTime slotEnd,
        BigDecimal amount,
        String status,
        LocalDateTime createdAt) {
}
