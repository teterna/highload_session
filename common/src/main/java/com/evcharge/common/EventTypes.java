package com.evcharge.common;

/** Values of the "type" field of BookingEvent. */
public final class EventTypes {

    // topic booking-events (sent by booking-service)
    public static final String BOOKING_REQUESTED = "BOOKING_REQUESTED";
    public static final String BOOKING_CONFIRMED = "BOOKING_CONFIRMED";
    public static final String BOOKING_CANCELLED = "BOOKING_CANCELLED";
    public static final String REFUND_REQUESTED = "REFUND_REQUESTED";

    // topic payment-events (sent by payment-service)
    public static final String PAYMENT_SUCCEEDED = "PAYMENT_SUCCEEDED";
    public static final String PAYMENT_FAILED = "PAYMENT_FAILED";

    private EventTypes() {
    }
}
