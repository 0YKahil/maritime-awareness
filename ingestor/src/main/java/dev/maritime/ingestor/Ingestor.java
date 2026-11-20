package dev.maritime.ingestor;

import dev.maritime.common.Heartbeat;
import dev.maritime.common.JsonCodec;
import dev.maritime.common.RawEnvelope;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.Consumer;

/** Filters messages by region and sends them to Kafka. */
final class Ingestor implements Consumer<RawEnvelope> {

    static final String RAW_TOPIC = "ais.raw";
    static final String HEARTBEAT_TOPIC = "ais.ingest.heartbeat";

    private static final Logger log = LoggerFactory.getLogger(Ingestor.class);

    private final Producer<String, String> producer;
    private final RegionFilter filter;
    private final JsonCodec codec;
    private final IngestStats stats;

    Ingestor(Producer<String, String> producer, RegionFilter filter, JsonCodec codec, IngestStats stats) {
        this.producer = producer;
        this.filter = filter;
        this.codec = codec;
        this.stats = stats;
    }

    @Override
    public void accept(RawEnvelope envelope) {
        stats.received.get(envelope.kind()).increment();
        stats.lastMessageAtMs.set(envelope.receivedAtMs());

        switch (filter.check(envelope)) {
            case OUTSIDE_REGION -> {
                stats.filteredOutsideRegion.increment();
                return;
            }
            case NO_POSITION -> stats.noPosition.increment();
            case KEEP -> { }
        }

        var record = new ProducerRecord<>(RAW_TOPIC, null, envelope.receivedAtMs(), envelope.mmsi(), codec.toJson(envelope));
        stats.sent.increment();
        producer.send(record, (metadata, error) -> {
            if (error == null) {
                stats.acked.increment();
            } else {
                stats.sendErrors.increment();
                log.warn("Send to {} failed for MMSI {}: {}", RAW_TOPIC, envelope.mmsi(), error.toString());
            }
        });
    }

    void sendHeartbeat(Heartbeat heartbeat) {
        producer.send(new ProducerRecord<>(HEARTBEAT_TOPIC, null, heartbeat.sentAtMs(), heartbeat.source(), codec.toJson(heartbeat)),
                (metadata, error) -> {
                    if (error != null) {
                        log.warn("Heartbeat send failed: {}", error.toString());
                    }
                });
    }
}
