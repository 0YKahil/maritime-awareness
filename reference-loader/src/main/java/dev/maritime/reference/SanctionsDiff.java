package dev.maritime.reference;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** What to write to a compacted topic so it matches the desired state: changed values and tombstones for removed keys. */
public record SanctionsDiff(Map<String, String> upserts, List<String> deletes, int unchanged) {

    public static SanctionsDiff between(Map<String, String> current, Map<String, String> desired) {
        Map<String, String> upserts = new LinkedHashMap<>();
        int unchanged = 0;
        for (var e : desired.entrySet()) {
            if (Objects.equals(current.get(e.getKey()), e.getValue())) {
                unchanged++;
            } else {
                upserts.put(e.getKey(), e.getValue());
            }
        }
        List<String> deletes = current.keySet().stream().filter(k -> !desired.containsKey(k)).sorted().toList();
        return new SanctionsDiff(upserts, deletes, unchanged);
    }
}
