package com.evcharge.common;

/** Alert about a broken connector (topic station-alerts, JSON). */
public record StationAlert(
        String eventId,
        String stationId,
        String connectorId,
        String message,
        long timestamp) {
}
