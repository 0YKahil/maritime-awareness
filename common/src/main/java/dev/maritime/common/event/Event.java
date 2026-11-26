package dev.maritime.common.event;

import dev.maritime.common.ais.RawRef;

import java.util.List;
import java.util.Map;

/** A detected maritime event; an update with the same eventId replaces the earlier one. */
public record Event(
        String eventId,
        String type,
        String mmsi,
        long startMs,
        Long endMs,
        double lat,
        double lon,
        double confidence,
        String explanation,
        Map<String, Object> details,
        List<RawRef> rawRefs) {
}
