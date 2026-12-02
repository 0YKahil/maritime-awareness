package dev.maritime.flink.sanctions;

import dev.maritime.common.sanctions.SanctionsMatch;
import dev.maritime.common.sanctions.VesselIdentity;

import java.util.List;

/** Per-vessel matching state: the identity last matched, its matches, and the id of the last alert sent. */
public record VesselSanctions(String mmsi, String imo, String name, List<SanctionsMatch> matches, String lastAlertId) {

    public VesselIdentity identity() {
        return new VesselIdentity(mmsi, imo, name);
    }

    public boolean sameIdentity(VesselIdentity other) {
        return identity().equals(other);
    }

    public VesselSanctions withMatches(List<SanctionsMatch> newMatches) {
        return new VesselSanctions(mmsi, imo, name, newMatches, lastAlertId);
    }

    public VesselSanctions withLastAlertId(String eventId) {
        return new VesselSanctions(mmsi, imo, name, matches, eventId);
    }
}
