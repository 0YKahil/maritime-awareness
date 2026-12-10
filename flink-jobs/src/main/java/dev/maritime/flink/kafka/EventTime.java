package dev.maritime.flink.kafka;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;

import java.time.Duration;

/** Watermark strategy for topics whose Kafka timestamp is the event time; aligned sources pause partitions that run ahead during replays. */
public final class EventTime {

    private EventTime() {}

    public static WatermarkStrategy<RawRecord> fromKafkaTimestamp(Duration maxOutOfOrderness, Duration idleTimeout,
                                                                  String alignmentGroup, Duration maxDrift) {
        return WatermarkStrategy.<RawRecord>forBoundedOutOfOrderness(maxOutOfOrderness)
                .withTimestampAssigner((record, ts) -> record.timestamp())
                .withIdleness(idleTimeout)
                .withWatermarkAlignment(alignmentGroup, maxDrift, Duration.ofSeconds(1));
    }
}
