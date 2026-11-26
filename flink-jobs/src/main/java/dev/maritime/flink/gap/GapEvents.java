package dev.maritime.flink.gap;

import dev.maritime.common.Geo;
import dev.maritime.common.event.Event;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Builds AIS_GAP events from confirmed gaps. */
final class GapEvents {

    static final String TYPE = "AIS_GAP";

    private GapEvents() {}

    static Event open(ConfirmedGap gap) {
        GapSignal s = gap.open();
        String explanation = String.format("%s stopped transmitting while moving at %s kn; other vessels were received in its cell in %d of %d windows",
                label(s), s.lastSogKn() == null ? "?" : String.format("%.1f", s.lastSogKn()),
                gap.coveredWindows(), gap.totalWindows());
        return new Event(eventId(s), TYPE, s.mmsi(), s.lastSeenMs(), null, s.lastLat(), s.lastLon(), gap.coverage(),
                explanation, baseDetails(gap), List.of(s.lastRef()));
    }

    static Event closed(ConfirmedGap gap, GapSignal closed) {
        GapSignal s = gap.open();
        long durationMs = closed.reappearedMs() - s.lastSeenMs();
        double distanceNm = Geo.distanceNm(s.lastLat(), s.lastLon(), closed.reappearedLat(), closed.reappearedLon());
        double impliedKn = Geo.impliedSpeedKn(s.lastLat(), s.lastLon(), s.lastSeenMs(),
                closed.reappearedLat(), closed.reappearedLon(), closed.reappearedMs());

        Map<String, Object> details = baseDetails(gap);
        details.put("durationMin", durationMs / 60_000);
        details.put("distanceNm", round(distanceNm));
        details.put("impliedSpeedKn", round(impliedKn));
        details.put("reappearedLat", closed.reappearedLat());
        details.put("reappearedLon", closed.reappearedLon());

        String explanation = String.format("%s was silent for %s and reappeared %.1f nm away (implied %.1f kn)",
                label(s), format(Duration.ofMillis(durationMs)), distanceNm, impliedKn);
        return new Event(eventId(s), TYPE, s.mmsi(), s.lastSeenMs(), closed.reappearedMs(), s.lastLat(), s.lastLon(),
                gap.coverage(), explanation, details, List.of(s.lastRef(), closed.reappearedRef()));
    }

    private static Map<String, Object> baseDetails(ConfirmedGap gap) {
        GapSignal s = gap.open();
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("gapId", s.gapId());
        details.put("name", s.name());
        details.put("cell", s.cell());
        details.put("lastSogKn", s.lastSogKn());
        details.put("coveredWindows", gap.coveredWindows());
        details.put("totalWindows", gap.totalWindows());
        return details;
    }

    private static String eventId(GapSignal s) {
        return TYPE + "-" + s.gapId();
    }

    private static String label(GapSignal s) {
        return s.name() == null ? "MMSI " + s.mmsi() : s.name() + " (" + s.mmsi() + ")";
    }

    private static String format(Duration d) {
        return d.toHours() + "h" + String.format("%02d", d.toMinutesPart()) + "m";
    }

    private static double round(double v) {
        return Math.round(v * 10) / 10.0;
    }
}
