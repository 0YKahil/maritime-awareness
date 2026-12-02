package dev.maritime.flink.identity;

import dev.maritime.common.event.Event;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ImoIdentityFunctionTest {

    private static final long T0 = 1_796_694_000_000L;

    @Test
    void oneImoUnderTwoMmsisEmitsOneEvent() throws Exception {
        var harness = new KeyedOneInputStreamOperatorTestHarness<String, ImoObservation, Event>(
                new KeyedProcessOperator<>(new ImoIdentityFunction(Duration.ofDays(30))), ImoObservation::imo, Types.STRING);
        harness.open();

        harness.processElement(new StreamRecord<>(new ImoObservation("9368235", "273129920", T0), T0));
        harness.processElement(new StreamRecord<>(new ImoObservation("9368235", "273129920", T0 + 1), T0 + 1));
        harness.processElement(new StreamRecord<>(new ImoObservation("9368235", "636222222", T0 + 2), T0 + 2));
        harness.processElement(new StreamRecord<>(new ImoObservation("9299173", "273337270", T0 + 3), T0 + 3));

        List<Event> events = harness.extractOutputValues();
        assertEquals(1, events.size());
        assertEquals("IMO:9368235-MULTI-MMSI-273129920-636222222", events.getFirst().eventId());
        assertEquals(List.of("273129920", "636222222"), events.getFirst().details().get("mmsis"));
        harness.close();
    }
}
