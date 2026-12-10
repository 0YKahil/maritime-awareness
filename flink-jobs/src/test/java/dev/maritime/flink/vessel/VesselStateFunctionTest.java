package dev.maritime.flink.vessel;

import dev.maritime.common.ais.EnrichedPosition;
import dev.maritime.common.ais.Position;
import dev.maritime.common.ais.QuarantineReason;
import dev.maritime.common.ais.RawRef;
import dev.maritime.common.ais.StaticInfo;
import dev.maritime.common.config.BoundingBox;
import dev.maritime.flink.gap.GapSettings;
import dev.maritime.flink.gap.GapSignal;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.co.KeyedCoProcessOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class VesselStateFunctionTest {

    private static final String MMSI = "230123456";
    private static final long T0 = 1_733_490_000_000L;
    private static final Duration TTL = Duration.ofDays(7);
    private static final long TWO_HOURS = Duration.ofHours(2).toMillis();
    static final GapSettings GAPS = new GapSettings(TWO_HOURS, 3, 5,
            List.of(new BoundingBox(59.0, 22.5, 60.8, 30.5)), true, 300_000, 1, 0.8, 900_000, TTL.toMillis());

    private KeyedTwoInputStreamOperatorTestHarness<String, Position, StaticInfo, EnrichedPosition> harness;

    @BeforeEach
    void setUp() throws Exception {
        harness = new KeyedTwoInputStreamOperatorTestHarness<>(
                new KeyedCoProcessOperator<>(new VesselStateFunction(50, TTL, GAPS)),
                Position::mmsi, StaticInfo::mmsi, Types.STRING);
        harness.open();
    }

    @AfterEach
    void tearDown() throws Exception {
        harness.close();
    }

    @Test
    void metadataBeforePositionEnrichesPosition() throws Exception {
        harness.processElement2(new StreamRecord<>(staticInfo(T0, "ARUNA CIHAN"), T0));
        harness.processElement1(new StreamRecord<>(position(T0 + 1000, 60.0, 25.0), T0 + 1000));
        flush(T0 + 1000);

        EnrichedPosition e = outputs().getFirst();
        assertEquals("ARUNA CIHAN", e.name());
        assertEquals("9543756", e.imo());
        assertEquals(193.0, e.lengthM());
    }

    @Test
    void positionBeforeMetadataIsEmittedWithoutNameThenEnriched() throws Exception {
        harness.processElement1(new StreamRecord<>(position(T0, 60.0, 25.0), T0));
        harness.processElement2(new StreamRecord<>(staticInfo(T0 + 1000, "ARUNA CIHAN"), T0 + 1000));
        harness.processElement1(new StreamRecord<>(position(T0 + 10_000, 60.0005, 25.0), T0 + 10_000));
        flush(T0 + 10_000);

        List<EnrichedPosition> out = outputs();
        assertNull(out.get(0).name());
        assertEquals("ARUNA CIHAN", out.get(1).name());
    }

    @Test
    void metadataReadAheadIsNotAppliedToEarlierPositions() throws Exception {
        harness.processElement2(new StreamRecord<>(staticInfo(T0 + 1000, "ARUNA CIHAN"), T0 + 1000));
        harness.processElement1(new StreamRecord<>(position(T0, 60.0, 25.0), T0));
        harness.processElement1(new StreamRecord<>(position(T0 + 10_000, 60.0005, 25.0), T0 + 10_000));
        flush(T0 + 10_000);

        List<EnrichedPosition> out = outputs();
        assertNull(out.get(0).name());
        assertEquals("ARUNA CIHAN", out.get(1).name());
    }

    @Test
    void teleportIsQuarantinedAndLastGoodKept() throws Exception {
        harness.processElement1(new StreamRecord<>(position(T0, 60.0, 25.0), T0));
        harness.processElement1(new StreamRecord<>(position(T0 + 10_000, 59.0, 25.0), T0 + 10_000));
        harness.processElement1(new StreamRecord<>(position(T0 + 20_000, 60.0005, 25.0), T0 + 20_000));
        flush(T0 + 20_000);

        assertEquals(2, outputs().size());
        assertEquals(List.of(QuarantineReason.IMPOSSIBLE_JUMP), quarantineReasons());
    }

    @Test
    void consistentPositionsAfterGlitchReplaceBadLastGood() throws Exception {
        harness.processElement1(new StreamRecord<>(position(T0, 0.5, 25.0), T0));
        harness.processElement1(new StreamRecord<>(position(T0 + 10_000, 60.0, 25.0), T0 + 10_000));
        harness.processElement1(new StreamRecord<>(position(T0 + 20_000, 60.0005, 25.0), T0 + 20_000));
        flush(T0 + 20_000);

        assertEquals(60.0005, outputs().getLast().position().lat());
        assertEquals(List.of(QuarantineReason.IMPOSSIBLE_JUMP), quarantineReasons());
    }

    @Test
    void gpsJitterWithinMinimumDistanceIsAccepted() throws Exception {
        harness.processElement1(new StreamRecord<>(position(T0, 60.0, 25.0), T0));
        harness.processElement1(new StreamRecord<>(position(T0 + 1000, 60.0005, 25.0), T0 + 1000));
        flush(T0 + 1000);

        assertEquals(2, outputs().size());
    }

    @Test
    void outOfOrderPositionsAreReorderedAndDuplicatesQuarantined() throws Exception {
        harness.processElement1(new StreamRecord<>(position(T0 + 10_000, 60.0, 25.0), T0 + 10_000));
        harness.processElement1(new StreamRecord<>(position(T0, 60.0, 25.0), T0));
        harness.processElement1(new StreamRecord<>(position(T0 + 10_000, 60.0, 25.0), T0 + 10_000));
        flush(T0 + 10_000);

        assertEquals(List.of(T0, T0 + 10_000), outputs().stream().map(e -> e.position().eventTimeMs()).toList());
        assertEquals(List.of(QuarantineReason.DUPLICATE), quarantineReasons());
    }

    @Test
    void positionBehindWatermarkIsQuarantined() throws Exception {
        harness.processElement1(new StreamRecord<>(position(T0 + 10_000, 60.0, 25.0), T0 + 10_000));
        flush(T0 + 10_000);
        harness.processElement1(new StreamRecord<>(position(T0, 60.0, 25.0), T0));

        assertEquals(1, outputs().size());
        assertEquals(List.of(QuarantineReason.OUT_OF_ORDER), quarantineReasons());
    }

    @Test
    void positionBufferedAtSameTimeAsReplacedGapTimerIsNotLost() throws Exception {
        harness.processElement1(new StreamRecord<>(position(T0, 60.0, 25.0), T0));
        harness.processElement1(new StreamRecord<>(position(T0 + TWO_HOURS, 60.0005, 25.0), T0 + TWO_HOURS));
        harness.processElement1(new StreamRecord<>(position(T0 + 10_000, 60.0001, 25.0), T0 + 10_000));
        flush(T0 + TWO_HOURS);

        assertEquals(List.of(T0, T0 + 10_000, T0 + TWO_HOURS), outputs().stream().map(e -> e.position().eventTimeMs()).toList());
    }

    @Test
    void stateIsClearedAfterSilence() throws Exception {
        harness.processElement2(new StreamRecord<>(staticInfo(T0, "ARUNA CIHAN"), T0));
        harness.processElement1(new StreamRecord<>(position(T0, 60.0, 25.0), T0));
        harness.processBothWatermarks(new Watermark(T0 + TTL.toMillis() + 1));
        harness.processElement1(new StreamRecord<>(position(T0 + TTL.toMillis() + 2, 10.0, 10.0), T0 + TTL.toMillis() + 2));
        flush(T0 + TTL.toMillis() + 2);

        EnrichedPosition last = outputs().getLast();
        assertEquals(10.0, last.position().lat());
        assertNull(last.name());
    }

    @Test
    void movingVesselSilentForMinGapOpensGapAndReappearanceClosesIt() throws Exception {
        harness.processElement2(new StreamRecord<>(staticInfo(T0, "ARUNA CIHAN"), T0));
        harness.processElement1(new StreamRecord<>(position(T0, 60.0, 25.0), T0));
        harness.processBothWatermarks(new Watermark(T0 + TWO_HOURS - 1));
        assertTrue(gapSignals().isEmpty());

        harness.processBothWatermarks(new Watermark(T0 + TWO_HOURS));
        long back = T0 + 3 * TWO_HOURS;
        harness.processElement1(new StreamRecord<>(position(back, 60.2, 25.5), back));
        flush(back);

        List<GapSignal> signals = gapSignals();
        assertEquals(2, signals.size());
        GapSignal open = signals.get(0);
        assertEquals(GapSignal.Kind.OPEN, open.kind());
        assertEquals(MMSI + "-" + T0, open.gapId());
        assertEquals("ARUNA CIHAN", open.name());
        assertEquals("600_125", open.cell());
        GapSignal closed = signals.get(1);
        assertEquals(GapSignal.Kind.CLOSED, closed.kind());
        assertEquals(back, closed.reappearedMs());
    }

    @Test
    void newPositionBeforeMinGapResetsTimer() throws Exception {
        harness.processElement1(new StreamRecord<>(position(T0, 60.0, 25.0), T0));
        harness.processElement1(new StreamRecord<>(position(T0 + 60_000, 60.003, 25.0), T0 + 60_000));
        harness.processBothWatermarks(new Watermark(T0 + TWO_HOURS + 1));
        assertTrue(gapSignals().isEmpty());

        harness.processBothWatermarks(new Watermark(T0 + 60_000 + TWO_HOURS));
        assertEquals(1, gapSignals().size());
    }

    @Test
    void slowVesselGoingSilentIsNotAGap() throws Exception {
        harness.processElement1(new StreamRecord<>(position(T0, 60.0, 25.0, 0.5), T0));
        harness.processBothWatermarks(new Watermark(T0 + 2 * TWO_HOURS));
        assertTrue(gapSignals().isEmpty());
    }

    @Test
    void vesselLastSeenNearRegionEdgeIsNotAGap() throws Exception {
        harness.processElement1(new StreamRecord<>(position(T0, 60.78, 25.0), T0));
        harness.processBothWatermarks(new Watermark(T0 + 2 * TWO_HOURS));
        assertTrue(gapSignals().isEmpty());
    }

    private void flush(long upTo) throws Exception {
        harness.processBothWatermarks(new Watermark(upTo));
    }

    private List<GapSignal> gapSignals() {
        var side = harness.getSideOutput(VesselStateFunction.GAPS);
        return side == null ? List.of() : side.stream().map(StreamRecord::getValue).toList();
    }

    private List<EnrichedPosition> outputs() {
        return harness.extractOutputValues();
    }

    private List<QuarantineReason> quarantineReasons() {
        var side = harness.getSideOutput(VesselStateFunction.QUARANTINE);
        return side == null ? List.of() : side.stream().map(r -> r.getValue().reason()).toList();
    }

    private static Position position(long t, double lat, double lon) {
        return position(t, lat, lon, 10.0);
    }

    private static Position position(long t, double lat, double lon, double sog) {
        return new Position(MMSI, t, t + 500, lat, lon, sog, 90.0, 90, 0, 0, true, new RawRef("ais.positions.clean", 0, t));
    }

    private static StaticInfo staticInfo(long t, String name) {
        return new StaticInfo(MMSI, t, t + 500, name, "V7WW7", "9543756", 70, "UST LUGA", null, 6.8, 193.0, 32.0, new RawRef("ais.static.clean", 0, t));
    }
}
