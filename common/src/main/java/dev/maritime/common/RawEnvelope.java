package dev.maritime.common;

import java.util.Objects;

/**
 * One message as received by the ingestor. {@code payload} is the original JSON
 */
public record RawEnvelope(
        String source,
        String mqttTopic,
        String mmsi,
        Kind kind,
        long receivedAtMs,
        String payload) {

    public enum Kind { LOCATION, METADATA, STATUS }

    public RawEnvelope {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(mqttTopic, "mqttTopic");
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(payload, "payload");
        // STATUS messages (vessels-v2/status) are not about a vessel, so they have no MMSI
        if (kind != Kind.STATUS) {
            Objects.requireNonNull(mmsi, "mmsi");
        }
    }
}
