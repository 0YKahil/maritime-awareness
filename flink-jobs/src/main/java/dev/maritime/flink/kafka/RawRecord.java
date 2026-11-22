package dev.maritime.flink.kafka;

/** A Kafka record value with its position in the topic. */
public record RawRecord(String topic, int partition, long offset, long timestamp, String value) {}
