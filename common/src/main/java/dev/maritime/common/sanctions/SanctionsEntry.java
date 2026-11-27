package dev.maritime.common.sanctions;

import java.util.List;

/** A sanctioned or shadow-fleet vessel from OpenSanctions. */
public record SanctionsEntry(
        String entityId,
        String name,
        List<String> aliases,
        List<String> normalizedNames,
        String imo,
        boolean imoValid,
        List<String> mmsis,
        String flag,
        List<String> topics,
        List<String> datasets,
        String url) {

    public boolean sanctioned() {
        return topics.contains("sanction");
    }

    public boolean shadowFleet() {
        return topics.contains("mare.shadow");
    }
}
