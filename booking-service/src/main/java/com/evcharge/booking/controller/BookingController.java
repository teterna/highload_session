package com.evcharge.booking.controller;

import java.util.List;
import java.util.UUID;

import com.evcharge.booking.model.Booking;
import com.evcharge.booking.model.BookingView;
import com.evcharge.booking.model.CreateBookingRequest;
import com.evcharge.booking.service.BookingService;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/bookings")
public class BookingController {

    private final BookingService bookingService;

    public BookingController(BookingService bookingService) {
        this.bookingService = bookingService;
    }

    /** Creates a PENDING booking. The final status (CONFIRMED / CANCELLED) comes later, asynchronously. */
    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public Booking create(@RequestBody CreateBookingRequest request) {
        return bookingService.createBooking(request);
    }

    /** readFrom: auto (default), primary or replica. */
    @GetMapping("/{id}")
    public BookingView get(@PathVariable UUID id, @RequestParam(defaultValue = "auto") String readFrom) {
        return bookingService.getBooking(id, readFrom);
    }

    @GetMapping
    public List<Booking> getByUser(@RequestParam String userId) {
        return bookingService.getBookingsOfUser(userId);
    }

    @PostMapping("/{id}/cancel")
    public Booking cancel(@PathVariable UUID id) {
        return bookingService.cancelByUser(id);
    }
}
