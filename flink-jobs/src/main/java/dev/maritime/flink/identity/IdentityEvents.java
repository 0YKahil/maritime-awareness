package dev.maritime.flink.identity;

import dev.maritime.common.ais.Position;
import dev.maritime.common.event.Event;
import dev.maritime.common.ontology.IdentityObservation;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Builds IDENTITY_CHANGE events. */
final class IdentityEvents {

    static final String TYPE = "IDENTITY_CHANGE";

    private IdentityEvents() {}

    static Event fieldChanged(String vesselId, Position p, long changedAtMs, IdentityObservation previous, String newValue) {
        boolean suspicious = previous.field().equals(IdentityFunction.IMO);
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("vesselId", vesselId);
        details.put("change", previous.field() + "_CHANGED");
        details.put("from", previous.value());
        details.put("to", newValue);
        details.put("previousFirstSeenMs", previous.firstSeenMs());
        details.put("previousLastSeenMs", previous.lastSeenMs());
        details.put("suspicious", suspicious);
        String explanation = String.format("MMSI %s changed %s from %s to %s%s", p.mmsi(),
                previous.field().toLowerCase().replace('_', ' '), previous.value(), newValue,
                suspicious ? " (an IMO should never change)" : "");
        return new Event(vesselId + "-IDCHANGE-" + previous.field() + "-" + changedAtMs, TYPE, p.mmsi(),
                changedAtMs, p.eventTimeMs(), p.lat(), p.lon(), suspicious ? 0.8 : 0.9, explanation, details, List.of(p.rawRef()));
    }

    static Event imoSharedByMmsis(ImoObservation obs, List<String> mmsis) {
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("vesselId", "IMO:" + obs.imo());
        details.put("change", "IMO_MULTIPLE_MMSI");
        details.put("imo", obs.imo());
        details.put("mmsis", mmsis);
        String explanation = String.format("IMO %s was reported by %d MMSIs: %s", obs.imo(), mmsis.size(), String.join(", ", mmsis));
        return new Event("IMO:" + obs.imo() + "-MULTI-MMSI-" + String.join("-", mmsis), TYPE, obs.mmsi(),
                obs.eventTimeMs(), obs.eventTimeMs(), 0, 0, 0.8, explanation, details, List.of());
    }
}
