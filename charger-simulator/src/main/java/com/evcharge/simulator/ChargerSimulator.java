package com.evcharge.simulator;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import com.evcharge.common.Topics;
import com.evcharge.common.avro.TelemetryReading;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Simulates charging connectors. Every tick each connector sends one reading to Kafka.
 * Message key = stationId, so all readings of one station go to the same partition (the order is kept).
 *
 * A connector is a small state machine:
 *   AVAILABLE -> CHARGING (battery grows 1-3% per tick, power falls after 80%) -> AVAILABLE
 *   any state -> FAULT (rare) -> AVAILABLE after some ticks
 */
@Component
public class ChargerSimulator {

    private static final Logger log = LoggerFactory.getLogger(ChargerSimulator.class);

    // the same four connectors as in the booking database: C1, C2, C3, C4
    private static final int[] MAX_POWER_KW = {150, 50, 22, 50};

    private final KafkaTemplate<String, TelemetryReading> kafka;
    private final List<Connector> connectors = new ArrayList<>();
    private final Random random = new Random();
    private long sent = 0;

    public ChargerSimulator(KafkaTemplate<String, TelemetryReading> kafka,
                            @Value("${simulator.stations}") int stations) {
        this.kafka = kafka;
        for (int s = 1; s <= stations; s++) {
            String stationId = String.format("S%03d", s);
            for (int c = 0; c < 4; c++) {
                connectors.add(new Connector(stationId, stationId + "-C" + (c + 1), MAX_POWER_KW[c]));
            }
        }
        log.info("Simulating {} connectors of {} stations", connectors.size(), stations);
    }

    @Scheduled(fixedRateString = "${simulator.interval-ms}")
    public void tick() {
        for (Connector c : connectors) {
            c.step(random);
            TelemetryReading reading = TelemetryReading.newBuilder()
                    .setStationId(c.stationId)
                    .setConnectorId(c.connectorId)
                    .setStatus(c.status)
                    .setPowerKw(c.powerKw)
                    .setSocPercent(c.soc)
                    .setTimestamp(System.currentTimeMillis())
                    .build();
            kafka.send(Topics.TELEMETRY, c.stationId, reading);
        }
        sent += connectors.size();
        if (sent % (connectors.size() * 10L) == 0) {
            log.info("Sent {} readings so far", sent);
        }
    }

    /** State of one connector. */
    private static class Connector {
        final String stationId;
        final String connectorId;
        final int maxPowerKw;

        String status = "AVAILABLE";
        double powerKw = 0;
        int soc = 0;
        int faultTicksLeft = 0;

        Connector(String stationId, String connectorId, int maxPowerKw) {
            this.stationId = stationId;
            this.connectorId = connectorId;
            this.maxPowerKw = maxPowerKw;
        }

        void step(Random random) {
            if (random.nextDouble() < 0.0005 && !status.equals("FAULT")) {
                status = "FAULT";
                faultTicksLeft = 20;
            }

            switch (status) {
                case "FAULT" -> {
                    powerKw = 0;
                    faultTicksLeft--;
                    if (faultTicksLeft <= 0) {
                        status = "AVAILABLE";
                        soc = 0;
                    }
                }
                case "CHARGING" -> {
                    soc = Math.min(100, soc + 1 + random.nextInt(3));
                    double taper = soc > 80 ? (100 - soc) / 20.0 + 0.1 : 1.0; // slower after 80%
                    powerKw = Math.round(maxPowerKw * taper * (0.9 + random.nextDouble() * 0.1) * 10) / 10.0;
                    if (soc >= 100) {
                        status = "AVAILABLE";
                        powerKw = 0;
                        soc = 0;
                    }
                }
                default -> { // AVAILABLE
                    powerKw = 0;
                    if (random.nextDouble() < 0.05) {
                        status = "CHARGING";
                        soc = 10 + random.nextInt(30);
                    }
                }
            }
        }
    }
}
