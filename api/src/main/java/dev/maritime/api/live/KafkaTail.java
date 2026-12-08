package dev.maritime.api.live;

import dev.maritime.common.JsonCodec;
import dev.maritime.common.Topics;
import dev.maritime.common.ais.EnrichedPosition;
import dev.maritime.common.event.Event;
import dev.maritime.common.ontology.IdentityObservation;
import dev.maritime.common.ontology.Vessel;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/** Reads the pipeline's output topics into LiveState on a background thread, reconnecting if Kafka goes away. */
public class KafkaTail implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(KafkaTail.class);
    private static final List<String> FROM_START = List.of(Topics.ONTOLOGY_VESSELS, Topics.ONTOLOGY_IDENTITY, Topics.EVENTS);
    private static final Duration RETRY_EVERY = Duration.ofSeconds(5);

    private final LiveState state;
    private final LiveProperties props;
    private final Clock clock;
    private final JsonCodec codec = new JsonCodec();

    private volatile boolean running;
    private Thread thread;

    public KafkaTail(LiveState state, LiveProperties props, Clock clock) {
        this.state = state;
        this.props = props;
        this.clock = clock;
    }

    @Override
    public void start() {
        running = true;
        thread = Thread.ofPlatform().name("kafka-tail").daemon().start(this::loop);
    }

    @Override
    public void stop() {
        running = false;
        if (thread != null) {
            thread.interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private void loop() {
        while (running) {
            try (var consumer = new KafkaConsumer<String, String>(consumerProps())) {
                List<TopicPartition> partitions = assign(consumer);
                state.setKafka(true, null);
                log.info("Tailing {} partitions from {}", partitions.size(), props.bootstrapServers());
                while (running) {
                    for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500))) {
                        apply(r);
                    }
                }
            } catch (Exception e) {
                if (!running) {
                    return;
                }
                state.setKafka(false, "Cannot read from Kafka at " + props.bootstrapServers() + ": " + e.getMessage());
                log.warn("Kafka tail failed, retrying in {}s: {}", RETRY_EVERY.toSeconds(), e.toString());
                try {
                    Thread.sleep(RETRY_EVERY);
                } catch (InterruptedException ie) {
                    return;
                }
            }
        }
    }

    private List<TopicPartition> assign(KafkaConsumer<String, String> consumer) {
        Map<String, List<TopicPartition>> byTopic = new HashMap<>();
        List<String> topics = new ArrayList<>(FROM_START);
        topics.add(Topics.POSITIONS_ENRICHED);
        topics.add(Topics.HEARTBEAT);
        for (String topic : topics) {
            var infos = consumer.partitionsFor(topic, Duration.ofSeconds(10));
            if (infos == null || infos.isEmpty()) {
                throw new IllegalStateException("topic " + topic + " does not exist");
            }
            byTopic.put(topic, infos.stream().map(i -> new TopicPartition(topic, i.partition())).toList());
        }
        List<TopicPartition> all = byTopic.values().stream().flatMap(List::stream).toList();
        consumer.assign(all);

        FROM_START.forEach(t -> consumer.seekToBeginning(byTopic.get(t)));

        long since = clock.millis() - Math.max(props.positionWindow().toMillis(), props.trackWindow().toMillis());
        Map<TopicPartition, Long> query = new HashMap<>();
        byTopic.get(Topics.POSITIONS_ENRICHED).forEach(tp -> query.put(tp, since));
        Map<TopicPartition, OffsetAndTimestamp> offsets = consumer.offsetsForTimes(query);
        offsets.forEach((tp, ot) -> {
            if (ot == null) {
                consumer.seekToEnd(List.of(tp));
            } else {
                consumer.seek(tp, ot.offset());
            }
        });

        List<TopicPartition> heartbeat = byTopic.get(Topics.HEARTBEAT);
        consumer.endOffsets(heartbeat).forEach((tp, end) -> consumer.seek(tp, Math.max(0, end - 1)));
        return all;
    }

    private void apply(ConsumerRecord<String, String> r) {
        try {
            switch (r.topic()) {
                case Topics.POSITIONS_ENRICHED -> state.onPosition(codec.fromJson(r.value(), EnrichedPosition.class));
                case Topics.ONTOLOGY_VESSELS -> state.onVessel(r.key(), r.value() == null ? null : codec.fromJson(r.value(), Vessel.class));
                case Topics.ONTOLOGY_IDENTITY -> state.onIdentity(codec.fromJson(r.value(), IdentityObservation.class));
                case Topics.EVENTS -> state.onEvent(codec.fromJson(r.value(), Event.class));
                case Topics.HEARTBEAT -> state.onHeartbeat(codec.heartbeatFromJson(r.value()));
                default -> { }
            }
        } catch (RuntimeException e) {
            log.warn("Skipping unreadable record {}-{}@{}: {}", r.topic(), r.partition(), r.offset(), e.getMessage());
        }
    }

    private Properties consumerProps() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, props.bootstrapServers());
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "2000");
        return p;
    }
}
