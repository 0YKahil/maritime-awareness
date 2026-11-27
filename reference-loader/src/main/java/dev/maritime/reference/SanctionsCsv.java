package dev.maritime.reference;

import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import dev.maritime.common.ais.Imo;
import dev.maritime.common.ais.VesselNames;
import dev.maritime.common.sanctions.SanctionsEntry;

import java.io.IOException;
import java.io.Reader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Reads the OpenSanctions maritime CSV and keeps sanctioned and shadow-fleet vessels. */
public final class SanctionsCsv {

    static final Set<String> KEPT_TOPICS = Set.of("sanction", "mare.shadow");

    private SanctionsCsv() {}

    public static List<SanctionsEntry> read(Reader csv) throws IOException {
        CsvMapper mapper = new CsvMapper();
        List<SanctionsEntry> entries = new ArrayList<>();
        try (MappingIterator<Map<String, String>> rows = mapper.readerForMapOf(String.class)
                .with(CsvSchema.emptySchema().withHeader())
                .readValues(csv)) {
            while (rows.hasNext()) {
                SanctionsEntry entry = toEntry(rows.next());
                if (entry != null) {
                    entries.add(entry);
                }
            }
        }
        return entries;
    }

    static SanctionsEntry toEntry(Map<String, String> row) {
        if (!"VESSEL".equals(row.get("type"))) {
            return null;
        }
        List<String> topics = split(row.get("risk"));
        if (topics.stream().noneMatch(KEPT_TOPICS::contains)) {
            return null;
        }
        String name = blankToNull(row.get("caption"));
        List<String> aliases = split(row.get("aliases"));
        Set<String> normalized = new LinkedHashSet<>();
        normalized.add(VesselNames.normalize(name));
        aliases.forEach(a -> normalized.add(VesselNames.normalize(a)));
        normalized.remove(null);

        String imo = Imo.normalize(row.get("imo"));
        List<String> mmsis = split(row.get("mmsi")).stream().filter(m -> m.matches("\\d{9}")).toList();
        return new SanctionsEntry(row.get("id"), name, aliases, List.copyOf(normalized), imo, Imo.isValid(imo),
                mmsis, blankToNull(row.get("flag")), topics, split(row.get("datasets")), blankToNull(row.get("url")));
    }

    private static List<String> split(String value) {
        if (value == null || value.isBlank()) {
            return List.of();
        }
        return Arrays.stream(value.split(";")).map(String::trim).filter(s -> !s.isEmpty()).distinct().toList();
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

}
