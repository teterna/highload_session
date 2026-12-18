package com.evcharge.telemetry.controller;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** SQL analytics on the telemetry table. Time is always UTC. */
@RestController
@RequestMapping("/api/analytics")
public class AnalyticsController {

    private final JdbcTemplate jdbc;

    public AnalyticsController(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    private static LocalDateTime minutesAgo(int minutes) {
        return LocalDateTime.now(ZoneOffset.UTC).minusMinutes(minutes);
    }

    /** Current state of every connector: the newest row of each connector (DISTINCT ON). */
    @GetMapping("/current-status")
    public List<Map<String, Object>> currentStatus() {
        return jdbc.queryForList(
                "SELECT DISTINCT ON (connector_id) connector_id, status, power_kw, soc_percent, "
                        + "ts AT TIME ZONE 'UTC' AS ts "
                        + "FROM telemetry_readings WHERE ts > ? "
                        + "ORDER BY connector_id, telemetry_readings.ts DESC",
                minutesAgo(2));
    }

    /** Average and maximum power of a station for every minute (GROUP BY + date_trunc). */
    @GetMapping("/stations/{stationId}/power")
    public List<Map<String, Object>> stationPower(@PathVariable String stationId,
                                                  @RequestParam(defaultValue = "10") int minutes) {
        return jdbc.queryForList(
                "SELECT date_trunc('minute', ts) AT TIME ZONE 'UTC' AS minute, "
                        + "round(avg(power_kw)::numeric, 1) AS avg_kw, max(power_kw) AS max_kw, count(*) AS readings "
                        + "FROM telemetry_readings WHERE station_id = ? AND ts > ? "
                        + "GROUP BY 1 ORDER BY 1",
                stationId, minutesAgo(minutes));
    }

    /** Ranking of connectors by average charging power (window function RANK). */
    @GetMapping("/top-connectors")
    public List<Map<String, Object>> topConnectors(@RequestParam(defaultValue = "10") int minutes) {
        return jdbc.queryForList(
                "SELECT connector_id, round(avg(power_kw)::numeric, 1) AS avg_kw, count(*) AS readings, "
                        + "RANK() OVER (ORDER BY avg(power_kw) DESC) AS rank "
                        + "FROM telemetry_readings WHERE status = 'CHARGING' AND ts > ? "
                        + "GROUP BY connector_id ORDER BY rank LIMIT 10",
                minutesAgo(minutes));
    }

    /** How many rows are in every partition (tableoid tells which partition a row is stored in). */
    @GetMapping("/partitions")
    public Map<String, Object> partitions() {
        List<Map<String, Object>> rows = jdbc.queryForList(
                "SELECT tableoid::regclass::text AS partition, count(*) AS rows, "
                        + "min(ts) AT TIME ZONE 'UTC' AS first_ts, max(ts) AT TIME ZONE 'UTC' AS last_ts "
                        + "FROM telemetry_readings GROUP BY 1 ORDER BY 1");
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("partitions", rows);
        return result;
    }

    /**
     * Shows the query plan. With the condition on ts only one partition is scanned (partition pruning),
     * with connectorId the B-tree index idx_tel_connector_ts is used.
     * Example: /api/analytics/explain?date=2026-12-10&connectorId=S001-C1
     */
    @GetMapping("/explain")
    public Map<String, Object> explain(@RequestParam LocalDate date,
                                       @RequestParam(required = false) String connectorId) {
        String sql = "SELECT count(*) FROM telemetry_readings WHERE ts >= '" + date + "' AND ts < '"
                + date.plusDays(1) + "'";
        if (connectorId != null) {
            if (!connectorId.matches("[A-Za-z0-9-]+")) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "bad connectorId");
            }
            sql += " AND connector_id = '" + connectorId + "'";
        }
        List<String> plan = jdbc.queryForList("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) " + sql, String.class);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("query", sql);
        result.put("plan", plan);
        return result;
    }
}
