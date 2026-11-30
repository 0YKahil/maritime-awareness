package dev.maritime.flink.sanctions;

import dev.maritime.common.sanctions.SanctionsMatch;
import dev.maritime.common.sanctions.VesselIdentity;

import java.util.List;

/** Per-vessel matching state: the identity last matched, its matches, and the last day an alert was sent. */
public record VesselSanctions(String mmsi, String imo, String name, List<SanctionsMatch> matches, Long lastAlertDay) {

    public VesselIdentity identity() {
        return new VesselIdentity(mmsi, imo, name);
    }

    public boolean sameIdentity(VesselIdentity other) {
        return identity().equals(other);
    }

    public VesselSanctions withMatches(List<SanctionsMatch> newMatches) {
        return new VesselSanctions(mmsi, imo, name, newMatches, lastAlertDay);
    }

    public VesselSanctions withLastAlertDay(long day) {
        return new VesselSanctions(mmsi, imo, name, matches, day);
    }
}
