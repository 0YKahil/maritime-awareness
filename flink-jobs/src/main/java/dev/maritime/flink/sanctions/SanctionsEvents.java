package dev.maritime.flink.sanctions;

import dev.maritime.common.ais.EnrichedPosition;
import dev.maritime.common.ais.Imo;
import dev.maritime.common.event.Event;
import dev.maritime.common.sanctions.SanctionsMatch;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** Builds SANCTIONED_VESSEL_SEEN and SHADOW_FLEET_VESSEL_SEEN events. */
final class SanctionsEvents {

    static final String SANCTIONED = "SANCTIONED_VESSEL_SEEN";
    static final String SHADOW_FLEET = "SHADOW_FLEET_VESSEL_SEEN";

    private SanctionsEvents() {}

    static Event seen(EnrichedPosition e, List<SanctionsMatch> strong) {
        var p = e.position();
        boolean sanctioned = strong.stream().anyMatch(SanctionsMatch::sanctioned);
        String type = sanctioned ? SANCTIONED : SHADOW_FLEET;
        String vesselId = vesselId(p.mmsi(), e.imo());
        String date = LocalDate.ofInstant(java.time.Instant.ofEpochMilli(p.eventTimeMs()), ZoneOffset.UTC).toString();
        SanctionsMatch best = strong.getFirst();

        List<Map<String, Object>> matches = strong.stream().map(m -> {
            Map<String, Object> d = new LinkedHashMap<>();
            d.put("entityId", m.entityId());
            d.put("method", m.method().name());
            d.put("confidence", m.confidence());
            d.put("entryName", m.entryName());
            d.put("sanctioned", m.sanctioned());
            d.put("shadowFleet", m.shadowFleet());
            d.put("datasets", m.datasets());
            d.put("url", m.url());
            return d;
        }).toList();

        Map<String, Object> details = new LinkedHashMap<>();
        details.put("vesselId", vesselId);
        details.put("name", e.name());
        details.put("imo", e.imo());
        details.put("shipType", e.shipType());
        details.put("sogKn", p.sogKn());
        details.put("matches", matches);

        String lists = strong.stream().flatMap(m -> m.datasets().stream()).distinct().sorted().collect(Collectors.joining(", "));
        String renamed = best.entryName() != null && e.name() != null && !best.entryName().equalsIgnoreCase(e.name())
                ? ", listed as " + best.entryName() : "";
        String explanation = String.format("%s (%s) is %s by %s%s; lists: %s",
                e.name() == null ? "Unnamed vessel" : e.name(), vesselId,
                sanctioned ? "sanctioned" : "a listed shadow-fleet vessel", best.method(), renamed, lists);

        String suffix = sanctioned ? "-SANCTIONED-" : "-SHADOW-";
        return new Event(vesselId + suffix + date, type, p.mmsi(), p.eventTimeMs(), p.eventTimeMs(), p.lat(), p.lon(),
                best.confidence(), explanation, details, List.of(p.rawRef()));
    }

    static String vesselId(String mmsi, String imo) {
        return Imo.isValid(imo) ? "IMO:" + imo : "MMSI:" + mmsi;
    }
}
