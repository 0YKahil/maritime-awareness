package dev.maritime.flink.identity;

import dev.maritime.common.ais.EnrichedPosition;
import dev.maritime.common.ais.Position;
import dev.maritime.common.ais.RawRef;
import dev.maritime.common.event.Event;
import dev.maritime.common.ontology.IdentityObservation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IdentityFunctionTest {

    private static final long T0 = 1_796_694_000_000L;
    private static final long HOUR = 3_600_000L;

    private KeyedOneInputStreamOperatorTestHarness<String, EnrichedPosition, Event> harness;

    @BeforeEach
    void setUp() throws Exception {
        harness = new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new IdentityFunction(Duration.ofDays(7))),
                e -> e.position().mmsi(), Types.STRING);
        harness.open();
    }

    @AfterEach
    void tearDown() throws Exception {
        harness.close();
    }

    @Test
    void firstIdentityIsObservedWithoutEvent() throws Exception {
        process("273129920", "FU HAI WAN", "UBCD1", "9368235", T0);
        process("273129920", "FU HAI WAN", "UBCD1", "9368235", T0 + 1000);

        assertTrue(harness.extractOutputValues().isEmpty());
        assertEquals(3, observations().size());
        assertEquals(1, imoObservations().size());
    }

    @Test
    void nameChangeEmitsEventAndClosesOldObservation() throws Exception {
        process("273129920", "FU HAI WAN", "UBCD1", "9368235", T0);
        process("273129920", "RAUKHTOPAZ", "UBCD1", "9368235", T0 + 60_000);
        assertTrue(harness.extractOutputValues().isEmpty());
        process("273129920", "RAUKHTOPAZ", "UBCD1", "9368235", T0 + 60_000 + HOUR);

        Event e = harness.extractOutputValues().getFirst();
        assertEquals(T0 + 60_000, e.startMs());
        assertEquals("IDENTITY_CHANGE", e.type());
        assertEquals("NAME_CHANGED", e.details().get("change"));
        assertEquals("FU HAI WAN", e.details().get("from"));
        assertEquals("RAUKHTOPAZ", e.details().get("to"));
        assertEquals(false, e.details().get("suspicious"));

        IdentityObservation closed = observations().stream()
                .filter(o -> o.value().equals("FU HAI WAN") && o.lastSeenMs() == T0 + 60_000).findFirst().orElseThrow();
        assertEquals(T0, closed.firstSeenMs());
    }

    @Test
    void imoChangeIsSuspicious() throws Exception {
        process("273129920", "X", null, "9368235", T0);
        process("273129920", "X", null, "9299173", T0 + 60_000);
        process("273129920", "X", null, "9299173", T0 + 60_000 + HOUR);

        Event e = harness.extractOutputValues().getFirst();
        assertEquals("IMO_CHANGED", e.details().get("change"));
        assertEquals(true, e.details().get("suspicious"));
        assertEquals(2, imoObservations().size());
    }

    @Test
    void garbledNameThatRevertsIsIgnored() throws Exception {
        process("273348430", "TRUVOR", "UBEG6", "9087398", T0);
        process("273348430", "TZUTOV A AP", "UBEG6(", "9087398", T0 + 60_000);
        process("273348430", "TZUTOV A AP", "UBEG6(", "9087398", T0 + 20 * 60_000);
        process("273348430", "TRUVOR", "UBEG6", "9087398", T0 + 22 * 60_000);
        process("273348430", "TRUVOR", "UBEG6", "9087398", T0 + 3 * HOUR);

        assertTrue(harness.extractOutputValues().isEmpty());
        assertTrue(observations().stream().noneMatch(o -> o.value().startsWith("TZUTOV") || o.value().equals("UBEG6(")));
    }

    @Test
    void flipFloppingNameNeverConfirms() throws Exception {
        process("246830000", "ALAMOSBORG", null, null, T0);
        for (int i = 0; i < 4; i++) {
            long t = T0 + i * HOUR / 2;
            process("246830000", "ALAMOSBORAT\"", null, null, t + 60_000);
            process("246830000", "ALAMOSBORG", null, null, t + 16 * 60_000);
        }
        process("246830000", "ALAMOSBORG", null, null, T0 + 4 * HOUR);

        assertTrue(harness.extractOutputValues().isEmpty());
    }

    @Test
    void positionsWithoutStaticInfoAreIgnored() throws Exception {
        var p = new Position("273129920", T0, T0, 60.0, 27.0, 10.0, 90.0, 90, 0, 0, true, new RawRef("t", 0, 0));
        harness.processElement(new StreamRecord<>(new EnrichedPosition(p, null, null, null, null, null, null), T0));
        assertTrue(observations().isEmpty());
    }

    private void process(String mmsi, String name, String callSign, String imo, long t) throws Exception {
        var p = new Position(mmsi, t, t + 500, 60.0, 27.0, 10.0, 90.0, 90, 0, 0, true, new RawRef("ais.positions.clean", 0, t));
        harness.processElement(new StreamRecord<>(new EnrichedPosition(p, name, callSign, imo, 80, 250.0, t), t));
    }

    private List<IdentityObservation> observations() {
        var side = harness.getSideOutput(IdentityFunction.OBSERVATIONS);
        return side == null ? List.of() : side.stream().map(StreamRecord::getValue).toList();
    }

    private List<ImoObservation> imoObservations() {
        var side = harness.getSideOutput(IdentityFunction.IMO_OBSERVATIONS);
        return side == null ? List.of() : side.stream().map(StreamRecord::getValue).toList();
    }
}
