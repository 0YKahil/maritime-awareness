package dev.maritime.flink.identity;

/** A new identity an MMSI started reporting, waiting to be confirmed. */
public record PendingIdentity(CurrentIdentity identity, long firstSeenMs) {}
