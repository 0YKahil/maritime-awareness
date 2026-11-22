package dev.maritime.common.ais;

/** Points back to the exact raw Kafka record a clean record came from. */
public record RawRef(String topic, int partition, long offset) {}
