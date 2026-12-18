package com.evcharge.payment.kafka;

import com.evcharge.common.BookingEvent;
import com.evcharge.common.Json;
import com.evcharge.common.Topics;
import com.evcharge.payment.service.PaymentService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Receives events of booking-service. */
@Component
public class BookingEventListener {

    private final PaymentService paymentService;

    public BookingEventListener(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @KafkaListener(topics = Topics.BOOKING_EVENTS)
    public void onMessage(String message) {
        BookingEvent event = Json.fromJson(message, BookingEvent.class);
        paymentService.handle(event);
    }
}
