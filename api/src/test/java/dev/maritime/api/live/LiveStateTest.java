package dev.maritime.api.live;

import dev.maritime.common.Heartbeat;
import dev.maritime.common.ais.EnrichedPosition;
import dev.maritime.common.ais.Position;
import dev.maritime.common.ais.RawRef;
import dev.maritime.common.event.Event;
import dev.maritime.common.ontology.Vessel;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class LiveStateTest {

    private static final long NOW = 1_796_700_000_000L;
    private LiveState state;

    @BeforeEach
    void setUp() {
        state = new LiveState(Clock.fixed(Instant.ofEpochMilli(NOW), ZoneOffset.UTC), Duration.ofMinutes(30), Duration.ofHours(2));
        state.setKafka(true, null);
    }

    @Test
    void keepsLatestPositionAndJoinsVesselStatus() {
        state.onPosition(position("273129920", NOW - 10_000, 60.1));
        state.onPosition(position("273129920", NOW - 20_000, 59.9));
        state.onVessel("IMO:9368235", vessel("273129920", true, false));

        LiveVessel v = state.snapshot().vessels().getFirst();
        assertThat(v.lat()).isEqualTo(60.1);
        assertThat(v.status()).isEqualTo(LiveVessel.ListingStatus.SANCTIONED);
        assertThat(v.flag()).isEqualTo("Russian Federation");
    }

    @Test
    void vesselsThatAgeOutOfTheWindowAreRemovedAndReported() {
        long[] now = {NOW};
        var moving = new Clock() {
            public ZoneOffset getZone() { return ZoneOffset.UTC; }
            public Clock withZone(java.time.ZoneId zone) { return this; }
            public Instant instant() { return Instant.ofEpochMilli(now[0]); }
        };
        state = new LiveState(moving, Duration.ofMinutes(30), Duration.ofHours(2));
        state.onPosition(position("230000001", NOW - Duration.ofMinutes(29).toMillis(), 60.0));
        state.onPosition(position("230000002", NOW - 1000, 60.0));
        state.drainUpdate();

        now[0] += Duration.ofMinutes(2).toMillis();
        LiveUpdate update = state.drainUpdate();
        assertThat(update.removed()).containsExactly("230000001");
        assertThat(state.snapshot().vessels()).extracting(LiveVessel::mmsi).containsExactly("230000002");
    }

    @Test
    void updatedEventReplacesEarlierVersion() {
        state.onEvent(event("AIS_GAP-1", "AIS_GAP", NOW - 1000, null));
        state.onEvent(event("AIS_GAP-1", "AIS_GAP", NOW - 1000, NOW));

        assertThat(state.snapshot().events()).hasSize(1);
        assertThat(state.snapshot().events().getFirst().endMs()).isEqualTo(NOW);
        assertThat(state.snapshot().stats().gapsLast24h()).isEqualTo(1);
    }

    @Test
    void tracksKeepOnePointPerStepAndDropOldPoints() {
        long tooOld = NOW - Duration.ofMinutes(130).toMillis();
        long beforeLiveWindow = NOW - Duration.ofMinutes(90).toMillis();
        state.onPosition(position("273129920", tooOld, 59.5));
        state.onPosition(position("273129920", beforeLiveWindow, 59.8));
        state.onPosition(position("273129920", NOW - 60_000, 60.0));
        state.onPosition(position("273129920", NOW - 50_000, 60.01));
        state.onPosition(position("273129920", NOW - 20_000, 60.02));

        Tracks t = state.tracks();
        assertThat(t.tracks()).hasSize(1);
        List<List<Object>> points = t.tracks().getFirst().points();
        assertThat(points).extracting(p -> p.get(0)).containsExactly(beforeLiveWindow, NOW - 60_000, NOW - 20_000);
        assertThat(state.snapshot().vessels().getFirst().lat()).isEqualTo(60.02);
    }

    @Test
    void feedStatusReflectsHeartbeats() {
        assertThat(state.snapshot().stats().feed().state()).isEqualTo(FeedStatus.State.INGESTOR_DOWN);

        state.onHeartbeat(new Heartbeat("digitraffic", "i", NOW - 5000, 10_000, true, 120, NOW - 2000));
        assertThat(state.snapshot().stats().feed().state()).isEqualTo(FeedStatus.State.LIVE);

        state.onHeartbeat(new Heartbeat("digitraffic", "i", NOW - 5000, 10_000, true, 0, NOW - 120_000));
        assertThat(state.snapshot().stats().feed().state()).isEqualTo(FeedStatus.State.STALE);

        state.setKafka(false, "Cannot read from Kafka");
        assertThat(state.snapshot().stats().feed().state()).isEqualTo(FeedStatus.State.KAFKA_UNREACHABLE);
    }

    @Test
    void detailIncludesConfirmedMatchesAndPossibleLeads() {
        state.onPosition(position("273129920", NOW - 1000, 60.1));
        state.onVessel("IMO:9368235", new Vessel("IMO:9368235", List.of(), "9368235", "273129920", "RAUKHTOPAZ", null, 80,
                "Russian Federation", 250.0, true, false, 0.95, List.of("fu-hai-wan", "other-lead"), NOW));
        state.onEvent(new Event("IMO:9368235-SANCTIONED-2026-12-08", "SANCTIONED_VESSEL_SEEN", "273129920", NOW - 1000, NOW - 1000,
                60.1, 27.0, 0.95, "x", Map.of("matches", List.of(Map.of("entityId", "fu-hai-wan", "method", "IMO"))), List.of()));

        VesselDetail d = state.detail("273129920");
        assertThat(d.sanctionsMatches()).hasSize(1);
        assertThat(d.possibleMatchIds()).containsExactly("other-lead");
        assertThat(d.events()).hasSize(1);
    }

    private static EnrichedPosition position(String mmsi, long t, double lat) {
        var p = new Position(mmsi, t, t + 500, lat, 27.0, 11.0, 90.0, 90, 0, 0, true, new RawRef("ais.raw", 0, t));
        return new EnrichedPosition(p, "RAUKHTOPAZ", "UBCD1", "9368235", 80, 250.0, t);
    }

    private static Vessel vessel(String mmsi, boolean sanctioned, boolean shadow) {
        return new Vessel("IMO:9368235", List.of(), "9368235", mmsi, "RAUKHTOPAZ", null, 80, "Russian Federation", 250.0,
                sanctioned, shadow, 0.95, List.of("fu-hai-wan"), NOW);
    }

    private static Event event(String id, String type, long start, Long end) {
        return new Event(id, type, "230000001", start, end, 60.0, 27.0, 1.0, "x", Map.of(), List.of());
    }
}
