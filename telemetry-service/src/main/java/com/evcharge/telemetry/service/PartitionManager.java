package com.evcharge.telemetry.service;

import java.time.LocalDate;
import java.time.ZoneOffset;

import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Creates the daily partitions of telemetry_readings: today and the next 7 days.
 * Runs at the start of the service (before the Kafka consumer starts) and then every hour.
 *
 * Why partitions? One day = one small table:
 *  - queries with a time condition read only the needed days (partition pruning)
 *  - old data can be removed with DROP TABLE instead of a slow DELETE
 *  - indexes of one partition are small and fit in memory
 */
@Component
public class PartitionManager {

    private static final Logger log = LoggerFactory.getLogger(PartitionManager.class);

    private final JdbcTemplate jdbc;

    public PartitionManager(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @PostConstruct
    @Scheduled(fixedDelay = 3600000)
    public void createPartitions() {
        LocalDate today = LocalDate.now(ZoneOffset.UTC);
        for (int i = 0; i <= 7; i++) {
            createPartition(today.plusDays(i));
        }
    }

    private void createPartition(LocalDate day) {
        // the name and the dates are built from a LocalDate, not from user input, so this is safe
        String name = "telemetry_readings_" + day.toString().replace("-", "");
        String sql = "CREATE TABLE IF NOT EXISTS " + name + " PARTITION OF telemetry_readings "
                + "FOR VALUES FROM ('" + day + "') TO ('" + day.plusDays(1) + "')";
        try {
            jdbc.execute(sql);
        } catch (Exception e) {
            // for example the default partition already contains rows of this day
            log.warn("Cannot create partition {}: {}", name, e.getMessage());
        }
    }
}
