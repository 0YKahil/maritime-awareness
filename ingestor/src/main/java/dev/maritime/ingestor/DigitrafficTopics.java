package dev.maritime.ingestor;

import dev.maritime.common.RawEnvelope.Kind;

import java.util.Optional;
import java.util.regex.Pattern;

/** Parses MMSI and message kind from a Digitraffic topic. */
final class DigitrafficTopics {

    static final String SUBSCRIPTION = "vessels-v2/+/+";

    private static final Pattern MMSI = Pattern.compile("\\d{1,9}");

    record Parsed(String mmsi, Kind kind) {}

    private DigitrafficTopics() {}

    static Optional<Parsed> parse(String topic) {
        String[] levels = topic.split("/");
        if (levels.length != 3 || !levels[0].equals("vessels-v2") || !MMSI.matcher(levels[1]).matches()) {
            return Optional.empty();
        }
        Kind kind = switch (levels[2]) {
            case "location", "locations" -> Kind.LOCATION;
            case "metadata" -> Kind.METADATA;
            default -> null;
        };
        return kind == null ? Optional.empty() : Optional.of(new Parsed(levels[1], kind));
    }
}
