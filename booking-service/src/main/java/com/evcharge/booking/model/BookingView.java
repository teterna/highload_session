package com.evcharge.booking.model;

/** A booking plus the information from which database it was read (primary or replica). */
public record BookingView(Booking booking, String readFrom) {
}
