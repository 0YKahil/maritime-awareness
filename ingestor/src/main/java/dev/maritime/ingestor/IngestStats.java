package dev.maritime.ingestor;

import dev.maritime.common.RawEnvelope.Kind;

import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/** Thread-safe ingest counters. */
final class IngestStats {

    final Map<Kind, LongAdder> received = new EnumMap<>(Kind.class);
    final LongAdder unknownTopics = new LongAdder();
    final LongAdder filteredOutsideRegion = new LongAdder();
    final LongAdder noPosition = new LongAdder();
    final LongAdder sent = new LongAdder();
    final LongAdder acked = new LongAdder();
    final LongAdder sendErrors = new LongAdder();
    final LongAdder reconnects = new LongAdder();
    final AtomicLong lastMessageAtMs = new AtomicLong(-1);

    IngestStats() {
        for (Kind kind : Kind.values()) {
            received.put(kind, new LongAdder());
        }
    }

    long totalReceived() {
        return received.values().stream().mapToLong(LongAdder::sum).sum();
    }

    long inFlight() {
        return sent.sum() - acked.sum() - sendErrors.sum();
    }
}
