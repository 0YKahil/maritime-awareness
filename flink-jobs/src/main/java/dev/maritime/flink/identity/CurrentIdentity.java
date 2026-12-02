package dev.maritime.flink.identity;

/** The identity values an MMSI is currently reporting. */
public record CurrentIdentity(String name, String callSign, String imo) {}
