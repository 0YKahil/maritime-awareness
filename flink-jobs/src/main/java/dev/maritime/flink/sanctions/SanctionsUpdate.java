package dev.maritime.flink.sanctions;

/** A record from ref.sanctions: the entry as JSON, or null when the entry was removed. */
public record SanctionsUpdate(String entityId, String json) {}
