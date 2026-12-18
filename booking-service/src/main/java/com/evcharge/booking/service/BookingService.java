package com.evcharge.booking.service;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

import com.evcharge.booking.model.Booking;
import com.evcharge.booking.model.BookingView;
import com.evcharge.booking.model.CreateBookingRequest;
import com.evcharge.booking.repository.BookingRepository;
import com.evcharge.common.BookingEvent;
import com.evcharge.common.EventTypes;
import com.evcharge.common.OutboxRepository;
import com.evcharge.common.ProcessedEvents;
import com.evcharge.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

/**
 * Business logic of bookings.
 *
 * Booking = a Saga:
 *   1. createBooking:  PENDING + event BOOKING_REQUESTED          (this service)
 *   2. payment-service charges the user, answers PAYMENT_SUCCEEDED or PAYMENT_FAILED
 *   3. onPaymentEvent: CONFIRMED or CANCELLED (compensation)       (this service)
 *   If the answer does not come in time, cancelExpiredBookings cancels the booking.
 */
@Service
public class BookingService {

    private static final Logger log = LoggerFactory.getLogger(BookingService.class);

    private final BookingRepository repository;
    private final OutboxRepository outbox;
    private final JdbcTemplate jdbc;

    @Value("${booking.pending-timeout-seconds}")
    private int pendingTimeoutSeconds;

    public BookingService(BookingRepository repository, OutboxRepository outbox, JdbcTemplate jdbc) {
        this.repository = repository;
        this.outbox = outbox;
        this.jdbc = jdbc;
    }

    // ------------------------------------------------------------------
    // 1. Create a booking
    // ------------------------------------------------------------------

    /**
     * One database transaction:
     *  - lock the connector row (FOR UPDATE), so two users cannot book the same connector at the same moment
     *  - check that the slot is free
     *  - insert the booking (PENDING)
     *  - insert the event into the outbox
     * The partial unique index uq_active_slot is the second protection against double booking.
     */
    @Transactional
    public Booking createBooking(CreateBookingRequest request) {
        validate(request);

        BigDecimal price = repository.lockActiveConnector(request.connectorId());
        if (price == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Connector not found or not active");
        }

        if (repository.isSlotTaken(request.connectorId(), request.slotStart())) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Slot is already booked");
        }

        Booking booking = new Booking(UUID.randomUUID(), request.userId(), request.connectorId(),
                request.slotStart(), request.slotStart().plusMinutes(30), price, "PENDING", LocalDateTime.now());
        repository.insert(booking);

        outbox.add(Topics.BOOKING_EVENTS, booking.connectorId(), BookingEvent.create(
                EventTypes.BOOKING_REQUESTED, booking.id().toString(), booking.userId(), booking.connectorId(),
                booking.slotStart().toString(), booking.amount(), null));

        return booking;
    }

    private void validate(CreateBookingRequest r) {
        if (r.userId() == null || r.userId().isBlank() || r.connectorId() == null || r.slotStart() == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "userId, connectorId and slotStart are required");
        }
        boolean wholeSlot = (r.slotStart().getMinute() == 0 || r.slotStart().getMinute() == 30)
                && r.slotStart().getSecond() == 0 && r.slotStart().getNano() == 0;
        if (!wholeSlot) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "slotStart must be hh:00 or hh:30");
        }
        if (r.slotStart().isBefore(LocalDateTime.now())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "slotStart must be in the future");
        }
    }

    // ------------------------------------------------------------------
    // 2. Answer from payment-service
    // ------------------------------------------------------------------

    @Transactional
    public void onPaymentEvent(BookingEvent event) {
        // idempotency: the same event can arrive twice, handle it only once
        if (!ProcessedEvents.firstTime(jdbc, event.eventId())) {
            log.info("Duplicate event {} ignored", event.eventId());
            return;
        }

        Booking booking = repository.findByIdForUpdate(UUID.fromString(event.bookingId()));
        if (booking == null) {
            log.warn("Booking {} not found for event {}", event.bookingId(), event.type());
            return;
        }

        if (EventTypes.PAYMENT_SUCCEEDED.equals(event.type())) {
            if ("PENDING".equals(booking.status())) {
                repository.updateStatus(booking.id(), "CONFIRMED");
                outbox.add(Topics.BOOKING_EVENTS, booking.connectorId(),
                        event.next(EventTypes.BOOKING_CONFIRMED, null));
            } else if ("CANCELLED".equals(booking.status())) {
                // the user paid, but the booking was already cancelled (timeout): give the money back
                log.warn("Payment for cancelled booking {}, asking for a refund", booking.id());
                outbox.add(Topics.BOOKING_EVENTS, booking.connectorId(),
                        event.next(EventTypes.REFUND_REQUESTED, "LATE_PAYMENT"));
            }
        } else if (EventTypes.PAYMENT_FAILED.equals(event.type())) {
            if ("PENDING".equals(booking.status())) {
                // compensation: the slot becomes free again
                repository.updateStatus(booking.id(), "CANCELLED");
                outbox.add(Topics.BOOKING_EVENTS, booking.connectorId(),
                        event.next(EventTypes.BOOKING_CANCELLED, event.reason()));
            }
        }
    }

    // ------------------------------------------------------------------
    // 3. Cancel by the user / by timeout
    // ------------------------------------------------------------------

    @Transactional
    public Booking cancelByUser(UUID bookingId) {
        Booking booking = repository.findByIdForUpdate(bookingId);
        if (booking == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Booking not found");
        }
        if ("CANCELLED".equals(booking.status())) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Booking is already cancelled");
        }

        repository.updateStatus(bookingId, "CANCELLED");

        BookingEvent cancelled = BookingEvent.create(EventTypes.BOOKING_CANCELLED, bookingId.toString(),
                booking.userId(), booking.connectorId(), booking.slotStart().toString(), booking.amount(),
                "CANCELLED_BY_USER");
        outbox.add(Topics.BOOKING_EVENTS, booking.connectorId(), cancelled);

        if ("CONFIRMED".equals(booking.status())) {
            outbox.add(Topics.BOOKING_EVENTS, booking.connectorId(),
                    cancelled.next(EventTypes.REFUND_REQUESTED, "CANCELLED_BY_USER"));
        }
        return repository.findByIdForUpdate(bookingId);
    }

    /** Called by BookingTimeoutJob. Cancels bookings that wait for the payment for too long. */
    @Transactional
    public int cancelExpiredBookings() {
        List<Booking> expired = repository.findExpiredPending(pendingTimeoutSeconds);
        for (Booking b : expired) {
            repository.updateStatus(b.id(), "CANCELLED");
            outbox.add(Topics.BOOKING_EVENTS, b.connectorId(), BookingEvent.create(
                    EventTypes.BOOKING_CANCELLED, b.id().toString(), b.userId(), b.connectorId(),
                    b.slotStart().toString(), b.amount(), "PAYMENT_TIMEOUT"));
            log.warn("Booking {} cancelled: no payment answer in {} seconds", b.id(), pendingTimeoutSeconds);
        }
        return expired.size();
    }

    // ------------------------------------------------------------------
    // Reads
    // ------------------------------------------------------------------

    public BookingView getBooking(UUID id, String readFrom) {
        boolean fromReplica = switch (readFrom) {
            case "auto", "primary" -> false;
            case "replica" -> true;
            default -> throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown readFrom");
        };
        String usedSource = fromReplica ? "replica" : "primary";
        Booking booking = repository.findById(id, fromReplica);
        if (booking == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Booking not found in " + usedSource);
        }
        return new BookingView(booking, usedSource);
    }

    public List<Booking> getBookingsOfUser(String userId) {
        return repository.findByUser(userId);
    }
}
