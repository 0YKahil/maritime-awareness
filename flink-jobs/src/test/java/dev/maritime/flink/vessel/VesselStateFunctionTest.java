package dev.maritime.flink.vessel;

import dev.maritime.common.ais.EnrichedPosition;
import dev.maritime.common.ais.Position;
import dev.maritime.common.ais.QuarantineReason;
import dev.maritime.common.ais.RawRef;
import dev.maritime.common.ais.StaticInfo;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.co.KeyedCoProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class VesselStateFunctionTest {

    private static final String MMSI = "230123456";
    private static final long T0 = 1_733_490_000_000L;
    private static final Duration TTL = Duration.ofDays(7);

    private KeyedTwoInputStreamOperatorTestHarness<String, Position, StaticInfo, EnrichedPosition> harness;

    @BeforeEach
    void setUp() throws Exception {
        harness = new KeyedTwoInputStreamOperatorTestHarness<>(
                new KeyedCoProcessOperator<>(new VesselStateFunction(50, TTL)),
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

        List<EnrichedPosition> out = outputs();
        assertNull(out.get(0).name());
        assertEquals("ARUNA CIHAN", out.get(1).name());
    }

    @Test
    void teleportIsQuarantinedAndLastGoodKept() throws Exception {
        harness.processElement1(new StreamRecord<>(position(T0, 60.0, 25.0), T0));
        harness.processElement1(new StreamRecord<>(position(T0 + 10_000, 59.0, 25.0), T0 + 10_000));
        harness.processElement1(new StreamRecord<>(position(T0 + 20_000, 60.0005, 25.0), T0 + 20_000));

        assertEquals(2, outputs().size());
        assertEquals(List.of(QuarantineReason.IMPOSSIBLE_JUMP), quarantineReasons());
    }

    @Test
    void consistentPositionsAfterGlitchReplaceBadLastGood() throws Exception {
        harness.processElement1(new StreamRecord<>(position(T0, 0.5, 25.0), T0));
        harness.processElement1(new StreamRecord<>(position(T0 + 10_000, 60.0, 25.0), T0 + 10_000));
        harness.processElement1(new StreamRecord<>(position(T0 + 20_000, 60.0005, 25.0), T0 + 20_000));

        assertEquals(60.0005, outputs().getLast().position().lat());
        assertEquals(List.of(QuarantineReason.IMPOSSIBLE_JUMP), quarantineReasons());
    }

    @Test
    void gpsJitterWithinMinimumDistanceIsAccepted() throws Exception {
        harness.processElement1(new StreamRecord<>(position(T0, 60.0, 25.0), T0));
        harness.processElement1(new StreamRecord<>(position(T0 + 1000, 60.0005, 25.0), T0 + 1000));

        assertEquals(2, outputs().size());
    }

    @Test
    void outOfOrderAndDuplicatePositionsAreQuarantined() throws Exception {
        harness.processElement1(new StreamRecord<>(position(T0 + 10_000, 60.0, 25.0), T0 + 10_000));
        harness.processElement1(new StreamRecord<>(position(T0, 60.0, 25.0), T0));
        harness.processElement1(new StreamRecord<>(position(T0 + 10_000, 60.0, 25.0), T0 + 10_000));

        assertEquals(1, outputs().size());
        assertEquals(List.of(QuarantineReason.OUT_OF_ORDER, QuarantineReason.DUPLICATE), quarantineReasons());
    }

    @Test
    void stateIsClearedAfterSilence() throws Exception {
        harness.processElement2(new StreamRecord<>(staticInfo(T0, "ARUNA CIHAN"), T0));
        harness.processElement1(new StreamRecord<>(position(T0, 60.0, 25.0), T0));
        harness.processBothWatermarks(new org.apache.flink.streaming.api.watermark.Watermark(T0 + TTL.toMillis() + 1));
        harness.processElement1(new StreamRecord<>(position(T0 + TTL.toMillis() + 2, 10.0, 10.0), T0 + TTL.toMillis() + 2));

        EnrichedPosition last = outputs().getLast();
        assertEquals(10.0, last.position().lat());
        assertNull(last.name());
    }

    private List<EnrichedPosition> outputs() {
        return harness.extractOutputValues();
    }

    private List<QuarantineReason> quarantineReasons() {
        var side = harness.getSideOutput(VesselStateFunction.QUARANTINE);
        return side == null ? List.of() : side.stream().map(r -> r.getValue().reason()).toList();
    }

    private static Position position(long t, double lat, double lon) {
        return new Position(MMSI, t, t + 500, lat, lon, 10.0, 90.0, 90, 0, 0, true, new RawRef("ais.positions.clean", 0, t));
    }

    private static StaticInfo staticInfo(long t, String name) {
        return new StaticInfo(MMSI, t, t + 500, name, "V7WW7", "9543756", 70, "UST LUGA", null, 6.8, 193.0, 32.0, new RawRef("ais.static.clean", 0, t));
    }
}
