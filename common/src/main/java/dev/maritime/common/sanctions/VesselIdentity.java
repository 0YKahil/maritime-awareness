package dev.maritime.common.sanctions;

/** The identifiers a vessel reports, as used for matching. */
public record VesselIdentity(String mmsi, String imo, String name) {}
