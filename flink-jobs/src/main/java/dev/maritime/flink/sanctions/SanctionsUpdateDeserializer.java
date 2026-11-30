package dev.maritime.flink.sanctions;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.nio.charset.StandardCharsets;

/** Reads ref.sanctions records, keeping tombstones. */
public final class SanctionsUpdateDeserializer implements KafkaRecordDeserializationSchema<SanctionsUpdate> {

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<SanctionsUpdate> out) {
        if (record.key() == null) {
            return;
        }
        String value = record.value() == null ? null : new String(record.value(), StandardCharsets.UTF_8);
        out.collect(new SanctionsUpdate(new String(record.key(), StandardCharsets.UTF_8), value));
    }

    @Override
    public TypeInformation<SanctionsUpdate> getProducedType() {
        return TypeInformation.of(SanctionsUpdate.class);
    }
}
