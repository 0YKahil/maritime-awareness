package dev.maritime.flink.identity;

/** An MMSI seen reporting a valid IMO. */
public record ImoObservation(String imo, String mmsi, long eventTimeMs) {}
