package dev.maritime.ingestor;

import dev.maritime.common.Heartbeat;
import dev.maritime.common.JsonCodec;
import dev.maritime.common.RawEnvelope;
import dev.maritime.common.RawEnvelope.Kind;
import dev.maritime.common.Topics;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class IngestorTest {

    private final MockProducer<String, String> producer =
            new MockProducer<>(false, null, new StringSerializer(), new StringSerializer());
    private final JsonCodec codec = new JsonCodec();
    private final IngestStats stats = new IngestStats();
    private final Ingestor ingestor = new Ingestor(producer, new RegionFilter(RegionFilterTest.GULF), codec, stats);

    @Test
    void sendsEnvelopeKeyedByMmsiWithReceiveTimestamp() {
        RawEnvelope env = RegionFilterTest.location("{\"lat\":60.1,\"lon\":24.9}");

        ingestor.accept(env);

        ProducerRecord<String, String> record = producer.history().getFirst();
        assertEquals(Topics.RAW, record.topic());
        assertEquals("230123456", record.key());
        assertEquals(env.receivedAtMs(), record.timestamp());
        assertEquals(env, codec.fromJson(record.value()));
    }

    @Test
    void dropsLocationsOutsideRegionButKeepsMetadata() {
        ingestor.accept(RegionFilterTest.location("{\"lat\":65.0,\"lon\":25.0}"));
        ingestor.accept(new RawEnvelope("digitraffic", "vessels-v2/273456789/metadata", "273456789", Kind.METADATA, 2_000, "{}"));

        assertEquals(List.of("273456789"), producer.history().stream().map(ProducerRecord::key).toList());
        assertEquals(1, stats.filteredOutsideRegion.sum());
        assertEquals(2, stats.totalReceived());
    }

    @Test
    void countsAcksAndErrors() {
        ingestor.accept(RegionFilterTest.location("{\"lat\":60.1,\"lon\":24.9}"));
        ingestor.accept(RegionFilterTest.location("{\"lat\":60.2,\"lon\":24.9}"));
        assertEquals(2, stats.inFlight());

        producer.completeNext();
        producer.errorNext(new RuntimeException("broker down"));

        assertEquals(1, stats.acked.sum());
        assertEquals(1, stats.sendErrors.sum());
        assertEquals(0, stats.inFlight());
    }

    @Test
    void heartbeatGoesToHeartbeatTopic() {
        var heartbeat = new Heartbeat("digitraffic", "id-1", 5_000, 10_000, true, 3, 4_900L);

        ingestor.sendHeartbeat(heartbeat);

        ProducerRecord<String, String> record = producer.history().getFirst();
        assertEquals(Topics.HEARTBEAT, record.topic());
        assertEquals("digitraffic", record.key());
        assertEquals(5_000L, record.timestamp());
        assertEquals(heartbeat, codec.heartbeatFromJson(record.value()));
    }
}
