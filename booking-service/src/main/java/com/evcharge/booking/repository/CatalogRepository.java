package com.evcharge.booking.repository;

import java.util.List;
import java.util.Map;

import org.springframework.stereotype.Repository;

@Repository
public class CatalogRepository {

    private final CatalogReads reads;

    public CatalogRepository(CatalogReads reads) {
        this.reads = reads;
    }

    public List<Map<String, Object>> findStations(String city) {
        String sql = "SELECT s.id, s.name, s.city, s.lat, s.lon, count(c.id) AS connectors "
                + "FROM stations s LEFT JOIN connectors c ON c.station_id = s.id "
                + (city != null ? "WHERE s.city = ? " : "")
                + "GROUP BY s.id ORDER BY s.id";
        return reads.query(jdbc -> city != null ? jdbc.queryForList(sql, city) : jdbc.queryForList(sql));
    }

    /** specs is a JSONB column, here we read single fields from it with the ->> operator. */
    public List<Map<String, Object>> findConnectors(String stationId) {
        return reads.query(jdbc -> jdbc.queryForList(
                "SELECT id, connector_type, max_power_kw, price_per_slot, status, "
                        + "(specs->>'cable_m')::int AS cable_m, "
                        + "(specs->>'liquid_cooled')::boolean AS liquid_cooled "
                        + "FROM connectors WHERE station_id = ? ORDER BY id",
                stationId));
    }

    public boolean connectorExists(String connectorId) {
        Integer count = reads.query(jdbc -> jdbc.queryForObject("SELECT count(*) FROM connectors WHERE id = ?",
                Integer.class, connectorId));
        return count != null && count > 0;
    }
}
