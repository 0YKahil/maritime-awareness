package dev.maritime.common.ontology;

import java.util.List;
import java.util.Objects;

/** The resolved vessel object: one per IMO, or per MMSI while no valid IMO is known. */
public record Vessel(
        String vesselId,
        List<String> mergedFrom,
        String imo,
        String mmsi,
        String name,
        String callSign,
        Integer shipType,
        String flag,
        Double lengthM,
        boolean sanctioned,
        boolean shadowFleet,
        Double bestMatchConfidence,
        List<String> matchedEntityIds,
        long updatedAtMs) {

    public boolean sameAs(Vessel other) {
        return other != null
                && Objects.equals(vesselId, other.vesselId) && Objects.equals(imo, other.imo)
                && Objects.equals(mmsi, other.mmsi) && Objects.equals(name, other.name)
                && Objects.equals(callSign, other.callSign) && Objects.equals(shipType, other.shipType)
                && Objects.equals(lengthM, other.lengthM) && sanctioned == other.sanctioned
                && shadowFleet == other.shadowFleet && Objects.equals(bestMatchConfidence, other.bestMatchConfidence)
                && Objects.equals(matchedEntityIds, other.matchedEntityIds);
    }
}
