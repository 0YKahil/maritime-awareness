package dev.maritime.common.sanctions;

import java.util.List;

/** A vessel matched to one sanctions entry. */
public record SanctionsMatch(
        String entityId,
        MatchMethod method,
        double confidence,
        String entryName,
        boolean sanctioned,
        boolean shadowFleet,
        List<String> datasets,
        String url) {
}
