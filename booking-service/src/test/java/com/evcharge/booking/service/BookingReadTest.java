package com.evcharge.booking.service;

import java.util.UUID;

import com.evcharge.booking.model.Booking;
import com.evcharge.booking.repository.BookingRepository;
import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class BookingReadTest {

    private final BookingService service = new BookingService(new BookingRepository(null, null, null) {
        @Override
        public Booking findById(UUID id, boolean fromReplica) {
            return new Booking(id, "alice", "S001-C1", null, null, null,
                    fromReplica ? "PENDING" : "CONFIRMED", null);
        }
    }, null, null);

    @Test
    void defaultReadReturnsLatestStatus() {
        var result = service.getBooking(UUID.randomUUID(), "auto");
        assertEquals("CONFIRMED", result.booking().status());
        assertEquals("primary", result.readFrom());
    }

    @Test
    void explicitReplicaReadCanReturnOldStatus() {
        var result = service.getBooking(UUID.randomUUID(), "replica");
        assertEquals("PENDING", result.booking().status());
        assertEquals("replica", result.readFrom());
    }

    @Test
    void rejectsAnUnknownReadSource() {
        var error = assertThrows(ResponseStatusException.class,
                () -> service.getBooking(UUID.randomUUID(), "unknown"));
        assertEquals(400, error.getStatusCode().value());
    }
}
