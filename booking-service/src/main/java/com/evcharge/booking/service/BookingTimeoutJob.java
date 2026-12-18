package com.evcharge.booking.service;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Runs every 5 seconds. Protects the system when payment-service is down or its answer is lost. */
@Component
public class BookingTimeoutJob {

    private final BookingService bookingService;

    public BookingTimeoutJob(BookingService bookingService) {
        this.bookingService = bookingService;
    }

    @Scheduled(fixedDelay = 5000)
    public void run() {
        bookingService.cancelExpiredBookings();
    }
}
