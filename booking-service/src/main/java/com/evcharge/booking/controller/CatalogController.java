package com.evcharge.booking.controller;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.evcharge.booking.repository.BookingRepository;
import com.evcharge.booking.repository.CatalogRepository;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** Catalog and availability. These are read-only queries, so they are served by the replica. */
@RestController
@RequestMapping("/api")
public class CatalogController {

    private final CatalogRepository catalogRepository;
    private final BookingRepository bookingRepository;

    public CatalogController(CatalogRepository catalogRepository, BookingRepository bookingRepository) {
        this.catalogRepository = catalogRepository;
        this.bookingRepository = bookingRepository;
    }

    @GetMapping("/stations")
    public List<Map<String, Object>> stations(@RequestParam(required = false) String city) {
        return catalogRepository.findStations(city);
    }

    @GetMapping("/stations/{stationId}/connectors")
    public List<Map<String, Object>> connectors(@PathVariable String stationId) {
        return catalogRepository.findConnectors(stationId);
    }

    /** All 48 slots (30 minutes) of one day with the flag "booked". */
    @GetMapping("/connectors/{connectorId}/availability")
    public Map<String, Object> availability(@PathVariable String connectorId, @RequestParam LocalDate date) {
        if (!catalogRepository.connectorExists(connectorId)) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Connector not found");
        }
        LocalDateTime dayStart = date.atStartOfDay();
        List<LocalDateTime> booked = bookingRepository.bookedSlots(connectorId, dayStart, dayStart.plusDays(1));

        List<Map<String, Object>> slots = new ArrayList<>();
        for (int i = 0; i < 48; i++) {
            LocalDateTime start = dayStart.plusMinutes(30L * i);
            Map<String, Object> slot = new LinkedHashMap<>();
            slot.put("slotStart", start);
            slot.put("booked", booked.contains(start));
            slots.add(slot);
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("connectorId", connectorId);
        result.put("date", date);
        result.put("bookedCount", booked.size());
        result.put("slots", slots);
        return result;
    }
}
