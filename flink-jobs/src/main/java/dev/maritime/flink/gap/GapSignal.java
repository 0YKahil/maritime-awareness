package dev.maritime.flink.gap;

import dev.maritime.common.ais.RawRef;

/** Sent from vessel state to the coverage check when a moving vessel goes silent (OPEN) and when it reappears (CLOSED). */
public record GapSignal(
        Kind kind,
        String gapId,
        String mmsi,
        String name,
        String cell,
        long lastSeenMs,
        double lastLat,
        double lastLon,
        Double lastSogKn,
        RawRef lastRef,
        Long reappearedMs,
        Double reappearedLat,
        Double reappearedLon,
        RawRef reappearedRef) {

    public enum Kind { OPEN, CLOSED }

    public long decideAtMs(GapSettings settings) {
        return lastSeenMs + settings.minGapMs() + settings.slackMs();
    }

    public GapSignal closedAt(long timeMs, double lat, double lon, RawRef ref) {
        return new GapSignal(Kind.CLOSED, gapId, mmsi, name, cell, lastSeenMs, lastLat, lastLon, lastSogKn, lastRef,
                timeMs, lat, lon, ref);
    }
}
