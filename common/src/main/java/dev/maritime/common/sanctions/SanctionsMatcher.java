package dev.maritime.common.sanctions;

import dev.maritime.common.ais.Imo;
import dev.maritime.common.ais.VesselNames;
import org.apache.commons.text.similarity.JaroWinklerSimilarity;
import org.apache.commons.text.similarity.LevenshteinDistance;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Indexes sanctions entries by IMO, MMSI and name block, and matches vessels against them. */
public final class SanctionsMatcher {

    private static final JaroWinklerSimilarity JARO_WINKLER = new JaroWinklerSimilarity();
    private static final LevenshteinDistance LEVENSHTEIN = new LevenshteinDistance(2);
    private static final int BLOCK_LENGTH = 3;
    private static final double MIN_LENGTH_RATIO = 0.8;

    private final double nameMinScore;
    private final Map<String, SanctionsEntry> byId = new HashMap<>();
    private final Map<String, Set<String>> idsByImo = new HashMap<>();
    private final Map<String, Set<String>> idsByMmsi = new HashMap<>();
    private final Map<String, Set<String>> idsByBlock = new HashMap<>();

    public SanctionsMatcher(double nameMinScore) {
        this.nameMinScore = nameMinScore;
    }

    public int size() {
        return byId.size();
    }

    public void put(SanctionsEntry entry) {
        remove(entry.entityId());
        byId.put(entry.entityId(), entry);
        if (entry.imoValid()) {
            index(idsByImo, entry.imo(), entry.entityId());
        }
        entry.mmsis().forEach(m -> index(idsByMmsi, m, entry.entityId()));
        entry.normalizedNames().forEach(n -> index(idsByBlock, block(compact(n)), entry.entityId()));
    }

    public void remove(String entityId) {
        SanctionsEntry old = byId.remove(entityId);
        if (old == null) {
            return;
        }
        if (old.imoValid()) {
            unindex(idsByImo, old.imo(), entityId);
        }
        old.mmsis().forEach(m -> unindex(idsByMmsi, m, entityId));
        old.normalizedNames().forEach(n -> unindex(idsByBlock, block(compact(n)), entityId));
    }

    /** All entries the vessel matches, one per entry with its strongest method, best first. */
    public List<SanctionsMatch> match(VesselIdentity vessel) {
        Set<String> candidates = new HashSet<>();
        String imo = Imo.isValid(vessel.imo()) ? vessel.imo() : null;
        String name = compact(VesselNames.normalize(vessel.name()));
        if (imo != null) {
            candidates.addAll(idsByImo.getOrDefault(imo, Set.of()));
        }
        if (vessel.mmsi() != null) {
            candidates.addAll(idsByMmsi.getOrDefault(vessel.mmsi(), Set.of()));
        }
        if (name != null) {
            candidates.addAll(idsByBlock.getOrDefault(block(name), Set.of()));
        }
        List<SanctionsMatch> matches = new ArrayList<>();
        for (String id : candidates) {
            SanctionsMatch m = match(vessel, imo, name, byId.get(id));
            if (m != null) {
                matches.add(m);
            }
        }
        matches.sort(Comparator.comparingDouble(SanctionsMatch::confidence).reversed().thenComparing(SanctionsMatch::entityId));
        return matches;
    }

    public boolean matches(VesselIdentity vessel, SanctionsEntry entry) {
        String imo = Imo.isValid(vessel.imo()) ? vessel.imo() : null;
        return match(vessel, imo, compact(VesselNames.normalize(vessel.name())), entry) != null;
    }

    private SanctionsMatch match(VesselIdentity vessel, String imo, String name, SanctionsEntry entry) {
        MatchMethod method = null;
        if (imo != null && entry.imoValid() && imo.equals(entry.imo())) {
            method = MatchMethod.IMO;
        } else if (vessel.mmsi() != null && entry.mmsis().contains(vessel.mmsi())) {
            method = MatchMethod.MMSI;
        } else if (name != null && entry.normalizedNames().stream()
                .anyMatch(n -> similarNames(name, compact(n)))) {
            method = MatchMethod.NAME;
        }
        if (method == null) {
            return null;
        }
        return new SanctionsMatch(entry.entityId(), method, method.confidence(), entry.name(),
                entry.sanctioned(), entry.shadowFleet(), new ArrayList<>(entry.datasets()), entry.url());
    }

    private boolean similarNames(String a, String b) {
        double lengthRatio = (double) Math.min(a.length(), b.length()) / Math.max(a.length(), b.length());
        return lengthRatio >= MIN_LENGTH_RATIO
                && JARO_WINKLER.apply(a, b) >= nameMinScore
                && LEVENSHTEIN.apply(a, b) >= 0;
    }

    private static String compact(String normalizedName) {
        return normalizedName == null ? null : normalizedName.replace(" ", "");
    }

    private static String block(String compactName) {
        return compactName.length() <= BLOCK_LENGTH ? compactName : compactName.substring(0, BLOCK_LENGTH);
    }

    private static void index(Map<String, Set<String>> index, String key, String id) {
        index.computeIfAbsent(key, k -> new HashSet<>()).add(id);
    }

    private static void unindex(Map<String, Set<String>> index, String key, String id) {
        Set<String> ids = index.get(key);
        if (ids != null) {
            ids.remove(id);
            if (ids.isEmpty()) {
                index.remove(key);
            }
        }
    }
}
