package dev.maritime.flink.kafka;

import dev.maritime.common.JsonCodec;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;

/** Writes records to Kafka as JSON with a chosen key and timestamp. */
public final class JsonRecordSerializer<T> implements KafkaRecordSerializationSchema<T> {

    public interface KeyFn<T> extends Serializable {
        String key(T value);
    }

    public interface TimestampFn<T> extends Serializable {
        long timestamp(T value);
    }

    public interface ValueFn<T> extends Serializable {
        Object value(T element);
    }

    private final String topic;
    private final KeyFn<T> keyFn;
    private final TimestampFn<T> timestampFn;
    private final ValueFn<T> valueFn;
    private transient JsonCodec codec;

    public JsonRecordSerializer(String topic, KeyFn<T> keyFn, TimestampFn<T> timestampFn) {
        this(topic, keyFn, timestampFn, e -> e);
    }

    /** A null value from valueFn is written as a tombstone. */
    public JsonRecordSerializer(String topic, KeyFn<T> keyFn, TimestampFn<T> timestampFn, ValueFn<T> valueFn) {
        this.topic = topic;
        this.keyFn = keyFn;
        this.timestampFn = timestampFn;
        this.valueFn = valueFn;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(T element, KafkaSinkContext context, Long timestamp) {
        if (codec == null) {
            codec = new JsonCodec();
        }
        String key = keyFn.key(element);
        Object value = valueFn.value(element);
        return new ProducerRecord<>(topic, null, timestampFn.timestamp(element),
                key == null ? null : key.getBytes(StandardCharsets.UTF_8),
                value == null ? null : codec.toJson(value).getBytes(StandardCharsets.UTF_8));
    }
}
