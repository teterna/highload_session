package com.evcharge.payment.controller;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** Read-only API to look at the payments (for the demo). */
@RestController
@RequestMapping("/api/payments")
public class PaymentController {

    private final JdbcTemplate jdbc;

    public PaymentController(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @GetMapping
    public List<Map<String, Object>> latest() {
        return jdbc.queryForList("SELECT * FROM payments ORDER BY created_at DESC LIMIT 50");
    }

    @GetMapping("/{bookingId}")
    public Map<String, Object> byBooking(@PathVariable UUID bookingId) {
        List<Map<String, Object>> rows = jdbc.queryForList("SELECT * FROM payments WHERE booking_id = ?", bookingId);
        if (rows.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "No payment for this booking");
        }
        return rows.get(0);
    }

    @GetMapping("/summary")
    public List<Map<String, Object>> summary() {
        return jdbc.queryForList(
                "SELECT status, count(*) AS payments, coalesce(sum(amount), 0) AS total FROM payments GROUP BY status");
    }
}
