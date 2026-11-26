package dev.maritime.flink.gap;

/** A vessel seen in a grid cell at a time. */
public record CellPing(String cell, String mmsi, long eventTimeMs) {}
