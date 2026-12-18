package com.evcharge.booking.repository;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

import com.evcharge.booking.model.Booking;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

/** All SQL for the bookings table. Writes use the primary, a few reads can use the replica. */
@Repository
public class BookingRepository {

    private final JdbcTemplate primary;
    private final JdbcTemplate replica;
    private final CatalogReads catalogReads;

    public BookingRepository(JdbcTemplate jdbcTemplate,
                             @Qualifier("replicaJdbcTemplate") JdbcTemplate replicaJdbcTemplate,
                             CatalogReads catalogReads) {
        this.primary = jdbcTemplate;
        this.replica = replicaJdbcTemplate;
        this.catalogReads = catalogReads;
    }

    private static final RowMapper<Booking> MAPPER = (ResultSet rs, int rowNum) -> mapBooking(rs);

    private static Booking mapBooking(ResultSet rs) throws SQLException {
        return new Booking(
                rs.getObject("id", UUID.class),
                rs.getString("user_id"),
                rs.getString("connector_id"),
                rs.getTimestamp("slot_start").toLocalDateTime(),
                rs.getTimestamp("slot_end").toLocalDateTime(),
                rs.getBigDecimal("amount"),
                rs.getString("status"),
                rs.getTimestamp("created_at").toLocalDateTime());
    }

    // ---------------- writes (primary) ----------------

    /** Locks the connector row until the end of the transaction. Returns the price or null if not found / not active. */
    public BigDecimal lockActiveConnector(String connectorId) {
        List<BigDecimal> prices = primary.queryForList(
                "SELECT price_per_slot FROM connectors WHERE id = ? AND status = 'ACTIVE' FOR UPDATE",
                BigDecimal.class, connectorId);
        return prices.isEmpty() ? null : prices.get(0);
    }

    public boolean isSlotTaken(String connectorId, LocalDateTime slotStart) {
        Integer count = primary.queryForObject(
                "SELECT count(*) FROM bookings WHERE connector_id = ? AND slot_start = ? "
                        + "AND status IN ('PENDING', 'CONFIRMED')",
                Integer.class, connectorId, slotStart);
        return count != null && count > 0;
    }

    public void insert(Booking b) {
        primary.update(
                "INSERT INTO bookings (id, user_id, connector_id, slot_start, slot_end, amount, status) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?)",
                b.id(), b.userId(), b.connectorId(), b.slotStart(), b.slotEnd(), b.amount(), b.status());
    }

    /** Reads the booking and locks the row, so two events for the same booking are handled one after another. */
    public Booking findByIdForUpdate(UUID id) {
        List<Booking> list = primary.query("SELECT * FROM bookings WHERE id = ? FOR UPDATE", MAPPER, id);
        return list.isEmpty() ? null : list.get(0);
    }

    public void updateStatus(UUID id, String newStatus) {
        primary.update("UPDATE bookings SET status = ?, updated_at = LOCALTIMESTAMP WHERE id = ?", newStatus, id);
    }

    public List<Booking> findExpiredPending(int timeoutSeconds) {
        return primary.query(
                "SELECT * FROM bookings WHERE status = 'PENDING' "
                        + "AND created_at < LOCALTIMESTAMP - make_interval(secs => ?) "
                        + "ORDER BY created_at LIMIT 100 FOR UPDATE SKIP LOCKED",
                MAPPER, timeoutSeconds);
    }

    // ---------------- reads ----------------

    public Booking findById(UUID id, boolean fromReplica) {
        JdbcTemplate jdbc = fromReplica ? replica : primary;
        try {
            return jdbc.queryForObject("SELECT * FROM bookings WHERE id = ?", MAPPER, id);
        } catch (EmptyResultDataAccessException e) {
            return null;
        }
    }

    public List<Booking> findByUser(String userId) {
        return primary.query("SELECT * FROM bookings WHERE user_id = ? ORDER BY created_at DESC LIMIT 50",
                MAPPER, userId);
    }

    /** Booked slots of a connector in one day. The condition on slot_start lets Postgres read only one partition. */
    public List<LocalDateTime> bookedSlots(String connectorId, LocalDateTime from, LocalDateTime to) {
        return catalogReads.query(jdbc -> jdbc.query(
                "SELECT slot_start FROM bookings WHERE connector_id = ? AND slot_start >= ? AND slot_start < ? "
                        + "AND status IN ('PENDING', 'CONFIRMED')",
                (rs, i) -> rs.getTimestamp("slot_start").toLocalDateTime(), connectorId, from, to));
    }
}
