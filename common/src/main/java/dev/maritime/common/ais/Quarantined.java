package dev.maritime.common.ais;

/** A rejected raw record with the reason and the original payload. */
public record Quarantined(
        QuarantineReason reason,
        String detail,
        String mmsi,
        long receivedAtMs,
        RawRef rawRef,
        String rawPayload) implements CleanResult {}
