package dev.maritime.ingestor;

import dev.maritime.common.JsonCodec;
import dev.maritime.common.config.ConfigLoader;
import dev.maritime.common.config.MaritimeConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class IngestorMain {

    private static final Logger log = LoggerFactory.getLogger(IngestorMain.class);

    private static final Duration HEALTH_INTERVAL = Duration.ofSeconds(10);

    record Args(String region, Path configDir, String bootstrapServers) {

        static Args parse(String[] argv) {
            String region = "gulf-of-finland";
            Path configDir = ConfigLoader.DEFAULT_CONFIG_DIR;
            String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
            for (int i = 0; i < argv.length; i++) {
                String value = i + 1 < argv.length ? argv[i + 1] : null;
                switch (argv[i]) {
                    case "--region" -> region = require(argv[i], value);
                    case "--config-dir" -> configDir = Path.of(require(argv[i], value));
                    case "--bootstrap-servers" -> bootstrap = require(argv[i], value);
                    default -> throw new IllegalArgumentException(
                            "Unknown argument " + argv[i] + ". Usage: [--region <id>] [--config-dir <dir>] [--bootstrap-servers <host:port>]");
                }
                i++;
            }
            return new Args(region, configDir, bootstrap);
        }

        private static String require(String flag, String value) {
            if (value == null) {
                throw new IllegalArgumentException(flag + " needs a value");
            }
            return value;
        }
    }

    public static void main(String[] argv) throws InterruptedException {
        Args args = Args.parse(argv);
        MaritimeConfig config = ConfigLoader.load(args.configDir(), args.region());
        String instanceId = UUID.randomUUID().toString();
        log.info("Starting ingestor {} for region {} -> Kafka {}", instanceId, config.region(), args.bootstrapServers());

        var stats = new IngestStats();
        var producer = new KafkaProducer<String, String>(producerProps(args.bootstrapServers(), instanceId));
        var ingestor = new Ingestor(producer, new RegionFilter(config.region()), new JsonCodec(), stats);
        var source = new DigitrafficMqttSource(stats);

        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "health-reporter");
            t.setDaemon(true);
            return t;
        });
        var health = new HealthReporter(stats, ingestor, source, instanceId, HEALTH_INTERVAL, Clock.systemUTC());
        scheduler.scheduleAtFixedRate(health, HEALTH_INTERVAL.toMillis(), HEALTH_INTERVAL.toMillis(), TimeUnit.MILLISECONDS);

        var stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down: disconnecting MQTT, flushing producer");
            source.close();
            scheduler.shutdownNow();
            producer.flush();
            producer.close(Duration.ofSeconds(10));
            log.info("Shutdown complete: received={} sent={} acked={} errors={} lost={}",
                    stats.totalReceived(), stats.sent.sum(), stats.acked.sum(), stats.sendErrors.sum(), stats.inFlight());
            stopped.countDown();
        }, "shutdown"));

        source.start(ingestor);
        stopped.await();
    }

    private static Properties producerProps(String bootstrapServers, String instanceId) {
        var props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "ingestor-" + instanceId);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "zstd");
        props.put(ProducerConfig.LINGER_MS_CONFIG, 50);
        return props;
    }
}
