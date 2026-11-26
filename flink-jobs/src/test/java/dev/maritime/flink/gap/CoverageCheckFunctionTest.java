package dev.maritime.flink.gap;

import dev.maritime.common.ais.RawRef;
import dev.maritime.common.config.BoundingBox;
import dev.maritime.common.event.Event;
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

class CoverageCheckFunctionTest {

    private static final String CELL = "600_125";
    private static final String MMSI = "230123456";
    private static final long T0 = 1_733_490_000_000L;
    private static final long MIN = 60_000;
    private static final long TWO_HOURS = Duration.ofHours(2).toMillis();
    private static final GapSettings SETTINGS = new GapSettings(TWO_HOURS, 3, 5,
            List.of(new BoundingBox(59.0, 22.5, 60.8, 30.5)), true, 5 * MIN, 1, 0.8, 15 * MIN, Duration.ofDays(7).toMillis());
    private static final long DECIDE_AT = T0 + TWO_HOURS + 15 * MIN;

    private KeyedTwoInputStreamOperatorTestHarness<String, CellPing, GapSignal, Event> harness;

    @BeforeEach
    void setUp() throws Exception {
        harness = new KeyedTwoInputStreamOperatorTestHarness<>(
                new KeyedCoProcessOperator<>(new CoverageCheckFunction(SETTINGS)),
                CellPing::cell, GapSignal::cell, Types.STRING);
        harness.open();
    }

    @AfterEach
    void tearDown() throws Exception {
        harness.close();
    }

    @Test
    void gapInBusyCellIsConfirmedAfterSlack() throws Exception {
        harness.processElement2(new StreamRecord<>(open(), T0));
        pingsEvery(5 * MIN, "276000001", T0, T0 + TWO_HOURS);

        harness.processBothWatermarks(new Watermark(DECIDE_AT - 1));
        assertTrue(events().isEmpty());

        harness.processBothWatermarks(new Watermark(DECIDE_AT));
        Event e = events().getFirst();
        assertEquals("AIS_GAP-" + MMSI + "-" + T0, e.eventId());
        assertNull(e.endMs());
        assertEquals(1.0, e.confidence());
    }

    @Test
    void gapWithNoOtherVesselsIsDropped() throws Exception {
        harness.processElement2(new StreamRecord<>(open(), T0));
        pingsEvery(5 * MIN, MMSI, T0, T0 + TWO_HOURS);

        harness.processBothWatermarks(new Watermark(DECIDE_AT));
        assertTrue(events().isEmpty());
    }

    @Test
    void gapWithPatchyCoverageIsDropped() throws Exception {
        harness.processElement2(new StreamRecord<>(open(), T0));
        pingsEvery(5 * MIN, "276000001", T0, T0 + TWO_HOURS / 2);

        harness.processBothWatermarks(new Watermark(DECIDE_AT));
        assertTrue(events().isEmpty());
    }

    @Test
    void reappearanceAfterConfirmationClosesEvent() throws Exception {
        harness.processElement2(new StreamRecord<>(open(), T0));
        pingsEvery(5 * MIN, "276000001", T0, T0 + TWO_HOURS);
        harness.processBothWatermarks(new Watermark(DECIDE_AT));

        long back = T0 + 3 * TWO_HOURS;
        harness.processElement2(new StreamRecord<>(open().closedAt(back, 60.2, 25.5, new RawRef("ais.positions.clean", 0, 2)), back));

        List<Event> events = events();
        assertEquals(2, events.size());
        Event closed = events.get(1);
        assertEquals(events.get(0).eventId(), closed.eventId());
        assertEquals(back, closed.endMs());
        assertEquals(360L, closed.details().get("durationMin"));
        assertEquals(2, closed.rawRefs().size());
    }

    @Test
    void reappearanceDuringSlackEmitsOpenThenClosedAtDecision() throws Exception {
        harness.processElement2(new StreamRecord<>(open(), T0));
        pingsEvery(5 * MIN, "276000001", T0, T0 + TWO_HOURS);
        long back = T0 + TWO_HOURS + 5 * MIN;
        harness.processElement2(new StreamRecord<>(open().closedAt(back, 60.1, 25.2, new RawRef("ais.positions.clean", 0, 2)), back));
        assertTrue(events().isEmpty());

        harness.processBothWatermarks(new Watermark(DECIDE_AT));
        List<Event> events = events();
        assertEquals(2, events.size());
        assertNull(events.get(0).endMs());
        assertEquals(back, events.get(1).endMs());
    }

    private void pingsEvery(long stepMs, String mmsi, long fromMs, long toMs) throws Exception {
        for (long t = fromMs; t < toMs; t += stepMs) {
            harness.processElement1(new StreamRecord<>(new CellPing(CELL, mmsi, t + MIN), t + MIN));
        }
    }

    private static GapSignal open() {
        return new GapSignal(GapSignal.Kind.OPEN, MMSI + "-" + T0, MMSI, "ARUNA CIHAN", CELL, T0, 60.0, 25.0, 12.0,
                new RawRef("ais.positions.clean", 0, 1), null, null, null, null);
    }

    private List<Event> events() {
        return harness.extractOutputValues();
    }
}
