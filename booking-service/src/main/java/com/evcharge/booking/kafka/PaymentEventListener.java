package com.evcharge.booking.kafka;

import com.evcharge.booking.service.BookingService;
import com.evcharge.common.BookingEvent;
import com.evcharge.common.Json;
import com.evcharge.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Receives the answers of payment-service. */
@Component
public class PaymentEventListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventListener.class);

    private final BookingService bookingService;

    public PaymentEventListener(BookingService bookingService) {
        this.bookingService = bookingService;
    }

    @KafkaListener(topics = Topics.PAYMENT_EVENTS)
    public void onMessage(String message) {
        BookingEvent event = Json.fromJson(message, BookingEvent.class);
        log.info("Received {} for booking {}", event.type(), event.bookingId());
        bookingService.onPaymentEvent(event);
    }
}
