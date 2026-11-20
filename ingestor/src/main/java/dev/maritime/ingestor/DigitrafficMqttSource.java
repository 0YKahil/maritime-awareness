package dev.maritime.ingestor;

import com.hivemq.client.mqtt.MqttClient;
import com.hivemq.client.mqtt.MqttGlobalPublishFilter;
import com.hivemq.client.mqtt.datatypes.MqttQos;
import com.hivemq.client.mqtt.mqtt3.Mqtt3AsyncClient;
import com.hivemq.client.mqtt.mqtt3.message.publish.Mqtt3Publish;
import dev.maritime.common.RawEnvelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** Live AIS feed from Digitraffic over MQTT. */
final class DigitrafficMqttSource implements PositionSource {

    private static final Logger log = LoggerFactory.getLogger(DigitrafficMqttSource.class);

    private static final String HOST = "meri.digitraffic.fi";
    private static final int PORT = 443;
    private static final String SOURCE = "digitraffic";

    private final IngestStats stats;
    private final Set<String> unknownTopicsLogged = ConcurrentHashMap.newKeySet();
    private final Mqtt3AsyncClient client;
    private volatile boolean everConnected;

    DigitrafficMqttSource(IngestStats stats) {
        this.stats = stats;
        this.client = MqttClient.builder()
                .useMqttVersion3()
                .identifier("maritime-awareness; " + UUID.randomUUID())
                .serverHost(HOST)
                .serverPort(PORT)
                .sslWithDefaultConfig()
                .webSocketConfig().serverPath("mqtt").applyWebSocketConfig()
                .automaticReconnect()
                    .initialDelay(1, TimeUnit.SECONDS)
                    .maxDelay(60, TimeUnit.SECONDS)
                    .applyAutomaticReconnect()
                .addConnectedListener(ctx -> onConnected())
                .addDisconnectedListener(ctx -> log.warn("MQTT disconnected ({}), reconnect attempt {}",
                        ctx.getCause().toString(), ctx.getReconnector().getAttempts() + 1))
                .buildAsync();
    }

    @Override
    public String name() {
        return SOURCE;
    }

    @Override
    public void start(Consumer<RawEnvelope> sink) {
        client.publishes(MqttGlobalPublishFilter.SUBSCRIBED, publish -> handle(publish, sink));
        client.connectWith().cleanSession(true).keepAlive(30).send()
                .whenComplete((ack, error) -> {
                    if (error != null) {
                        log.warn("Initial MQTT connect failed, retrying automatically: {}", error.toString());
                    }
                });
    }

    @Override
    public boolean isConnected() {
        return client.getState().isConnected();
    }

    @Override
    public void close() {
        try {
            client.disconnect().get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            log.warn("MQTT disconnect did not complete cleanly: {}", e.toString());
        }
    }

    private void onConnected() {
        if (everConnected) {
            stats.reconnects.increment();
            log.info("MQTT reconnected to {}, re-subscribing", HOST);
        } else {
            everConnected = true;
            log.info("MQTT connected to {}", HOST);
        }
        client.subscribeWith().topicFilter(DigitrafficTopics.SUBSCRIPTION).qos(MqttQos.AT_MOST_ONCE).send()
                .whenComplete((ack, error) -> {
                    if (error != null) {
                        log.error("Subscribe to {} failed", DigitrafficTopics.SUBSCRIPTION, error);
                    } else {
                        log.info("Subscribed to {}", DigitrafficTopics.SUBSCRIPTION);
                    }
                });
    }

    private void handle(Mqtt3Publish publish, Consumer<RawEnvelope> sink) {
        long receivedAtMs = System.currentTimeMillis();
        String topic = publish.getTopic().toString();
        var parsed = DigitrafficTopics.parse(topic);
        if (parsed.isEmpty()) {
            stats.unknownTopics.increment();
            String suffix = topic.substring(topic.lastIndexOf('/') + 1);
            if (unknownTopicsLogged.add(suffix)) {
                log.info("Ignoring unrecognised topic type '{}' (e.g. {})", suffix, topic);
            }
            return;
        }
        String payload = new String(publish.getPayloadAsBytes(), StandardCharsets.UTF_8);
        sink.accept(new RawEnvelope(SOURCE, topic, parsed.get().mmsi(), parsed.get().kind(), receivedAtMs, payload));
    }
}
