package dev.maritime.flink.kafka;

import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

/** Builds the Kafka sources and sinks the jobs share. */
public final class KafkaIO {

    private KafkaIO() {}

    /** Resumes from the group's committed offsets, or reads from the beginning on the first run. */
    public static KafkaSource<RawRecord> source(String bootstrapServers, String groupId, String... topics) {
        return KafkaSource.<RawRecord>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(topics)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setDeserializer(new RawRecordDeserializer())
                .build();
    }

    /** Always reads the whole topic on a fresh start; used for compacted reference topics. */
    public static <T> KafkaSource<T> referenceSource(String bootstrapServers, String groupId, String topic,
                                                     KafkaRecordDeserializationSchema<T> deserializer) {
        return KafkaSource.<T>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(topic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(deserializer)
                .build();
    }

    public static <T> KafkaSink<T> jsonSink(String bootstrapServers, String topic,
                                            JsonRecordSerializer.KeyFn<T> keyFn,
                                            JsonRecordSerializer.TimestampFn<T> timestampFn) {
        return sink(bootstrapServers, new JsonRecordSerializer<>(topic, keyFn, timestampFn));
    }

    public static <T> KafkaSink<T> sink(String bootstrapServers, JsonRecordSerializer<T> serializer) {
        return KafkaSink.<T>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(serializer)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }
}
