package dev.maritime.common;

import java.util.Objects;

/** A raw message from the feed, payload untouched. */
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
        if (kind != Kind.STATUS) {
            Objects.requireNonNull(mmsi, "mmsi");
        }
    }
}
