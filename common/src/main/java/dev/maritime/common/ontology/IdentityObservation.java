package dev.maritime.common.ontology;

/** One value an MMSI has reported for an identity field, with when it was first and last seen. */
public record IdentityObservation(String mmsi, String field, String value, long firstSeenMs, long lastSeenMs) {}
