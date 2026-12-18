package com.evcharge.booking.controller;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Endpoints for the demo of PostgreSQL streaming replication. */
@RestController
@RequestMapping("/api/admin")
public class ReplicationController {

    private final JdbcTemplate primary;
    private final JdbcTemplate replica;

    public ReplicationController(JdbcTemplate jdbcTemplate,
                                 @Qualifier("replicaJdbcTemplate") JdbcTemplate replicaJdbcTemplate) {
        this.primary = jdbcTemplate;
        this.replica = replicaJdbcTemplate;
    }

    /** State of the replication seen from the primary and from the replica. */
    @GetMapping("/replication")
    public Map<String, Object> replication() {
        Map<String, Object> result = new LinkedHashMap<>();

        // the primary knows its replicas (WAL = write ahead log, lag is measured in bytes of WAL)
        List<Map<String, Object>> replicas = primary.queryForList(
                "SELECT client_addr::text AS replica_address, state, sync_state, "
                        + "pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) AS lag_bytes "
                        + "FROM pg_stat_replication");
        result.put("primary_sees_replicas", replicas);

        // the replica knows that it is a replica
        result.put("replica", replica.queryForMap(
                "SELECT pg_is_in_recovery() AS is_replica, "
                        + "pg_is_wal_replay_paused() AS replay_paused, "
                        + "pg_last_wal_replay_lsn()::text AS replayed_up_to"));
        return result;
    }

    /** Demo: the replica stops applying changes, so it becomes stale. */
    @PostMapping("/replica/pause")
    public String pause() {
        replica.execute("SELECT pg_wal_replay_pause()");
        return "Replica replay is PAUSED. New data from the primary will not be visible on the replica.";
    }

    @PostMapping("/replica/resume")
    public String resume() {
        replica.execute("SELECT pg_wal_replay_resume()");
        return "Replica replay is RESUMED.";
    }
}
