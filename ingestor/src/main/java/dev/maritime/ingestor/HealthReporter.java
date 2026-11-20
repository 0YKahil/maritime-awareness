package dev.maritime.ingestor;

import dev.maritime.common.Heartbeat;
import dev.maritime.common.RawEnvelope.Kind;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;

/** Logs ingest stats and sends heartbeats. */
final class HealthReporter implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(HealthReporter.class);

    private final IngestStats stats;
    private final Ingestor ingestor;
    private final PositionSource source;
    private final String instanceId;
    private final Duration interval;
    private final Clock clock;

    private long prevLocations;
    private long prevMetadata;
    private long prevFiltered;
    private long prevTotal;

    HealthReporter(IngestStats stats, Ingestor ingestor, PositionSource source, String instanceId, Duration interval, Clock clock) {
        this.stats = stats;
        this.ingestor = ingestor;
        this.source = source;
        this.instanceId = instanceId;
        this.interval = interval;
        this.clock = clock;
    }

    @Override
    public void run() {
        try {
            report();
        } catch (RuntimeException e) {
            log.error("Health report failed", e);
        }
    }

    private void report() {
        long now = clock.millis();
        long locations = stats.received.get(Kind.LOCATION).sum();
        long metadata = stats.received.get(Kind.METADATA).sum();
        long filtered = stats.filteredOutsideRegion.sum();
        long total = stats.totalReceived();
        long last = stats.lastMessageAtMs.get();
        double seconds = interval.toMillis() / 1000.0;

        log.info("loc/s={} meta/s={} filtered/s={} | total sent={} acked={} errors={} inFlight={} noPosition={} unknownTopics={} reconnects={} | connected={} lastMsg={}",
                rate(locations - prevLocations, seconds),
                rate(metadata - prevMetadata, seconds),
                rate(filtered - prevFiltered, seconds),
                stats.sent.sum(), stats.acked.sum(), stats.sendErrors.sum(), stats.inFlight(),
                stats.noPosition.sum(), stats.unknownTopics.sum(), stats.reconnects.sum(),
                source.isConnected(), last < 0 ? "never" : ((now - last) / 1000) + "s ago");

        ingestor.sendHeartbeat(new Heartbeat(source.name(), instanceId, now, interval.toMillis(),
                source.isConnected(), total - prevTotal, last < 0 ? null : last));

        prevLocations = locations;
        prevMetadata = metadata;
        prevFiltered = filtered;
        prevTotal = total;
    }

    private static String rate(long count, double seconds) {
        return String.format("%.1f", count / seconds);
    }
}
