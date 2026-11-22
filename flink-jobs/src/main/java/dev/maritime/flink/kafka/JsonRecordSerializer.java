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

    private final String topic;
    private final KeyFn<T> keyFn;
    private final TimestampFn<T> timestampFn;
    private transient JsonCodec codec;

    public JsonRecordSerializer(String topic, KeyFn<T> keyFn, TimestampFn<T> timestampFn) {
        this.topic = topic;
        this.keyFn = keyFn;
        this.timestampFn = timestampFn;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(T element, KafkaSinkContext context, Long timestamp) {
        if (codec == null) {
            codec = new JsonCodec();
        }
        String key = keyFn.key(element);
        return new ProducerRecord<>(topic, null, timestampFn.timestamp(element),
                key == null ? null : key.getBytes(StandardCharsets.UTF_8),
                codec.toJson(element).getBytes(StandardCharsets.UTF_8));
    }
}
