package dev.maritime.common;

import java.util.Objects;

/** Periodic "ingestor is alive" record. */
public record Heartbeat(
        String source,
        String instanceId,
        long sentAtMs,
        long intervalMs,
        boolean connected,
        long messagesSinceLast,
        Long lastMessageAtMs) {

    public Heartbeat {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(instanceId, "instanceId");
    }
}
