package dev.maritime.reference;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.maritime.common.JsonCodec;
import dev.maritime.common.Topics;
import dev.maritime.common.sanctions.SanctionsEntry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/** Downloads the OpenSanctions maritime list and syncs it to the compacted ref.sanctions topic. */
public final class SanctionsLoaderMain {

    private static final Logger log = LoggerFactory.getLogger(SanctionsLoaderMain.class);

    private static final String INDEX_URL = "https://data.opensanctions.org/datasets/latest/maritime/index.json";
    private static final Path DEFAULT_FILE = Path.of("data", "reference", "maritime.csv");

    public static void main(String[] argv) throws Exception {
        String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        Path file = null;
        for (int i = 0; i < argv.length; i += 2) {
            String value = i + 1 < argv.length ? argv[i + 1] : null;
            if (value == null) {
                throw new IllegalArgumentException(argv[i] + " needs a value");
            }
            switch (argv[i]) {
                case "--file" -> file = Path.of(value);
                case "--bootstrap-servers" -> bootstrap = value;
                default -> throw new IllegalArgumentException("Unknown argument " + argv[i] + ". Usage: [--file <csv>] [--bootstrap-servers <host:port>]");
            }
        }
        if (file == null) {
            file = download(DEFAULT_FILE);
        }

        List<SanctionsEntry> entries;
        try (var reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            entries = SanctionsCsv.read(reader);
        }
        logStats(entries);

        JsonCodec codec = new JsonCodec();
        Map<String, String> desired = new LinkedHashMap<>();
        entries.forEach(e -> desired.put(e.entityId(), codec.toJson(e)));

        Map<String, String> current = readCurrent(bootstrap);
        SanctionsDiff diff = SanctionsDiff.between(current, desired);
        publish(bootstrap, diff);
        log.info("{}: {} written, {} removed, {} unchanged", Topics.REF_SANCTIONS, diff.upserts().size(), diff.deletes().size(), diff.unchanged());
    }

    private static Path download(Path target) throws IOException, InterruptedException {
        HttpClient http = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NORMAL).connectTimeout(Duration.ofSeconds(20)).build();
        JsonNode index = new ObjectMapper().readTree(http.send(HttpRequest.newBuilder(URI.create(INDEX_URL)).build(),
                HttpResponse.BodyHandlers.ofString()).body());
        String csvUrl = null;
        for (JsonNode resource : index.path("resources")) {
            if ("maritime.csv".equals(resource.path("name").asText())) {
                csvUrl = resource.path("url").asText();
            }
        }
        if (csvUrl == null) {
            throw new IllegalStateException("maritime.csv not listed in " + INDEX_URL);
        }
        Files.createDirectories(target.getParent());
        log.info("Downloading {} (dataset updated {})", csvUrl, index.path("updated_at").asText());
        HttpResponse<Path> response = http.send(HttpRequest.newBuilder(URI.create(csvUrl)).build(), HttpResponse.BodyHandlers.ofFile(target));
        if (response.statusCode() != 200) {
            throw new IOException("Download failed with HTTP " + response.statusCode());
        }
        return target;
    }

    private static Map<String, String> readCurrent(String bootstrap) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        Map<String, String> current = new HashMap<>();
        try (var consumer = new KafkaConsumer<String, String>(props)) {
            List<TopicPartition> partitions = consumer.partitionsFor(Topics.REF_SANCTIONS).stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            while (partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofSeconds(1))) {
                    if (r.value() == null) {
                        current.remove(r.key());
                    } else {
                        current.put(r.key(), r.value());
                    }
                }
            }
        }
        return current;
    }

    private static void publish(String bootstrap, SanctionsDiff diff) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "zstd");
        try (var producer = new KafkaProducer<String, String>(props)) {
            diff.upserts().forEach((k, v) -> producer.send(new ProducerRecord<>(Topics.REF_SANCTIONS, k, v)));
            diff.deletes().forEach(k -> producer.send(new ProducerRecord<>(Topics.REF_SANCTIONS, k, null)));
            producer.flush();
        }
    }

    private static void logStats(List<SanctionsEntry> entries) {
        long sanctioned = entries.stream().filter(SanctionsEntry::sanctioned).count();
        long shadow = entries.stream().filter(SanctionsEntry::shadowFleet).count();
        long noImo = entries.stream().filter(e -> e.imo() == null).count();
        long badImo = entries.stream().filter(e -> e.imo() != null && !e.imoValid()).count();
        long withMmsi = entries.stream().filter(e -> !e.mmsis().isEmpty()).count();
        log.info("Parsed {} vessels: {} sanctioned, {} shadow fleet; {} without IMO, {} failing IMO check digit, {} with MMSI",
                entries.size(), sanctioned, shadow, noImo, badImo, withMmsi);
    }
}
