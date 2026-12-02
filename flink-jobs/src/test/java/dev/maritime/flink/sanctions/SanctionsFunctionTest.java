package dev.maritime.flink.sanctions;

import dev.maritime.common.JsonCodec;
import dev.maritime.common.ais.EnrichedPosition;
import dev.maritime.common.ais.Position;
import dev.maritime.common.ais.RawRef;
import dev.maritime.common.event.Event;
import dev.maritime.common.ontology.Vessel;
import dev.maritime.flink.identity.VesselUpdate;
import dev.maritime.common.sanctions.SanctionsEntry;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.co.CoBroadcastWithKeyedOperator;
import org.apache.flink.streaming.util.KeyedBroadcastOperatorTestHarness;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SanctionsFunctionTest {

    private static final long T0 = 1_796_694_000_000L;
    private static final long HOUR = 3_600_000L;
    private static final JsonCodec CODEC = new JsonCodec();

    private KeyedBroadcastOperatorTestHarness<String, EnrichedPosition, SanctionsUpdate, Event> harness;

    @BeforeEach
    void setUp() throws Exception {
        harness = newHarness();
        harness.open();
    }

    @AfterEach
    void tearDown() throws Exception {
        harness.close();
    }

    @Test
    void imoMatchAlertsOncePerDay() throws Exception {
        harness.processBroadcastElement(put("fu-hai-wan", "Fu Hai Wan", "FU HAI WAN", "9368235", List.of(), "sanction"), T0);
        harness.processElement(position("273129920", "9368235", "RAUKHTOPAZ", T0), T0);
        harness.processElement(position("273129920", "9368235", "RAUKHTOPAZ", T0 + HOUR), T0 + HOUR);
        harness.processElement(position("273129920", "9368235", "RAUKHTOPAZ", T0 + 24 * HOUR), T0 + 24 * HOUR);

        List<Event> events = events();
        assertEquals(2, events.size());
        Event e = events.getFirst();
        assertEquals("SANCTIONED_VESSEL_SEEN", e.type());
        assertEquals("IMO:9368235-SANCTIONED-2026-12-08", e.eventId());
        assertEquals(0.95, e.confidence());
        assertTrue(e.explanation().contains("listed as Fu Hai Wan"));
    }

    @Test
    void strongerIdentityLaterTheSameDayGetsCorrectedAlert() throws Exception {
        harness.processBroadcastElement(put("veles", "Veles", "VELES", "9299173", List.of("273337270"), "sanction"), T0);
        harness.processElement(position("273337270", null, null, T0), T0);
        harness.processElement(position("273337270", "9299173", "VELES", T0 + 1000), T0 + 1000);
        harness.processElement(position("273337270", "9299173", "VELES", T0 + 2000), T0 + 2000);

        List<Event> events = events();
        assertEquals(List.of("MMSI:273337270-SANCTIONED-2026-12-08", "IMO:9299173-SANCTIONED-2026-12-08"),
                events.stream().map(Event::eventId).toList());
    }

    @Test
    void nameOnlyMatchNeverAlerts() throws Exception {
        harness.processBroadcastElement(put("century", "NS Century", "NS CENTURY", "9116412", List.of(), "sanction"), T0);
        harness.processElement(position("230000001", null, "N.S. CENTURY", T0), T0);
        assertTrue(events().isEmpty());
    }

    @Test
    void shadowFleetOnlyEntryGetsItsOwnEventType() throws Exception {
        harness.processBroadcastElement(put("pearl", "Marine Pearl", "MARINE PEARL", "9229350", List.of(), "mare.shadow"), T0);
        harness.processElement(position("352978181", "9229350", "MARINE PEARL", T0), T0);
        assertEquals("SHADOW_FLEET_VESSEL_SEEN", events().getFirst().type());
    }

    @Test
    void listUpdateMatchesVesselAlreadySeen() throws Exception {
        harness.processElement(position("273129920", "9368235", "RAUKHTOPAZ", T0), T0);
        harness.processBroadcastElement(put("fu-hai-wan", "Fu Hai Wan", "FU HAI WAN", "9368235", List.of(), "sanction"), T0);
        harness.processElement(position("273129920", "9368235", "RAUKHTOPAZ", T0 + 1000), T0 + 1000);
        assertEquals(1, events().size());
    }

    @Test
    void removedEntryStopsAlertsWithoutRestart() throws Exception {
        harness.processBroadcastElement(put("fu-hai-wan", "Fu Hai Wan", "FU HAI WAN", "9368235", List.of(), "sanction"), T0);
        harness.processElement(position("273129920", "9368235", "RAUKHTOPAZ", T0), T0);
        harness.processBroadcastElement(new SanctionsUpdate("fu-hai-wan", null), T0);
        harness.processElement(position("273129920", "9368235", "RAUKHTOPAZ", T0 + 24 * HOUR), T0 + 24 * HOUR);
        assertEquals(1, events().size());
    }

    @Test
    void stateSurvivesSnapshotAndRestore() throws Exception {
        harness.processBroadcastElement(put("veles", "Veles", "VELES", "9299173", List.of("273337270"), "sanction"), T0);
        harness.processElement(position("273337270", "9299173", "VELES", T0), T0);
        OperatorSubtaskState snapshot = harness.snapshot(1, T0);
        harness.close();

        harness = newHarness();
        harness.initializeState(snapshot);
        harness.open();
        harness.processElement(position("273337270", "9299173", "VELES", T0 + HOUR), T0 + HOUR);
        harness.processElement(position("273337270", "9299173", "VELES", T0 + 24 * HOUR), T0 + 24 * HOUR);
        assertEquals(1, events().size());
    }

    @Test
    void provisionalVesselIsMergedWhenValidImoArrives() throws Exception {
        harness.processElement(position("273129920", null, null, T0), T0);
        harness.processElement(position("273129920", "9368235", "RAUKHTOPAZ", T0 + 1000), T0 + 1000);

        List<VesselUpdate> updates = vesselUpdates();
        assertEquals(List.of("MMSI:273129920", "MMSI:273129920", "IMO:9368235"), updates.stream().map(VesselUpdate::vesselId).toList());
        assertEquals(null, updates.get(1).vessel());
        Vessel merged = updates.get(2).vessel();
        assertEquals(List.of("MMSI:273129920"), merged.mergedFrom());
        assertEquals("Russian Federation", merged.flag());
    }

    @Test
    void unchangedVesselIsNotRepublished() throws Exception {
        harness.processElement(position("273129920", "9368235", "RAUKHTOPAZ", T0), T0);
        harness.processElement(position("273129920", "9368235", "RAUKHTOPAZ", T0 + 1000), T0 + 1000);
        assertEquals(1, vesselUpdates().size());
    }

    @Test
    void vesselShowsSanctionsStatus() throws Exception {
        harness.processBroadcastElement(put("fu-hai-wan", "Fu Hai Wan", "FU HAI WAN", "9368235", List.of(), "sanction"), T0);
        harness.processElement(position("273129920", "9368235", "RAUKHTOPAZ", T0), T0);
        Vessel v = vesselUpdates().getFirst().vessel();
        assertTrue(v.sanctioned());
        assertEquals(0.95, v.bestMatchConfidence());
        assertEquals(List.of("fu-hai-wan"), v.matchedEntityIds());
    }

    private List<VesselUpdate> vesselUpdates() {
        var side = harness.getSideOutput(SanctionsFunction.VESSELS);
        return side == null ? List.of() : side.stream().map(r -> r.getValue()).toList();
    }

    private static KeyedBroadcastOperatorTestHarness<String, EnrichedPosition, SanctionsUpdate, Event> newHarness() throws Exception {
        return new KeyedBroadcastOperatorTestHarness<>(
                new CoBroadcastWithKeyedOperator<>(new SanctionsFunction(0.92, Duration.ofDays(7)), List.of(SanctionsFunction.SANCTIONS)),
                e -> e.position().mmsi(), Types.STRING, 1, 1, 0);
    }

    private List<Event> events() {
        return harness.extractOutputValues();
    }

    private static SanctionsUpdate put(String id, String name, String normalized, String imo, List<String> mmsis, String topic) {
        var entry = new SanctionsEntry(id, name, List.of(), List.of(normalized), imo, true, mmsis, "ru",
                List.of(topic), List.of("eu_fsf"), "https://example.org/" + id);
        return new SanctionsUpdate(id, CODEC.toJson(entry));
    }

    private static EnrichedPosition position(String mmsi, String imo, String name, long t) {
        var p = new Position(mmsi, t, t + 500, 60.1, 27.0, 11.0, 90.0, 90, 0, 0, true, new RawRef("ais.positions.clean", 0, t));
        return new EnrichedPosition(p, name, null, imo, 80, 250.0, t);
    }
}
