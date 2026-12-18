package com.evcharge.notification.kafka;

import com.evcharge.common.BookingEvent;
import com.evcharge.common.Json;
import com.evcharge.common.StationAlert;
import com.evcharge.common.Topics;
import com.evcharge.notification.service.NotificationService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class NotificationListener {

    private final NotificationService service;

    public NotificationListener(NotificationService service) {
        this.service = service;
    }

    @KafkaListener(topics = Topics.BOOKING_EVENTS)
    public void onBookingEvent(String message) {
        service.onBookingEvent(Json.fromJson(message, BookingEvent.class));
    }

    @KafkaListener(topics = Topics.STATION_ALERTS)
    public void onStationAlert(String message) {
        service.onStationAlert(Json.fromJson(message, StationAlert.class));
    }
}
