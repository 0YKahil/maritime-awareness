package dev.maritime.common.sanctions;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SanctionsMatcherTest {

    private SanctionsMatcher matcher;

    @BeforeEach
    void setUp() {
        matcher = new SanctionsMatcher(0.92);
        matcher.put(entry("veles", "Veles", List.of("VELES"), "9299173", true, List.of()));
        matcher.put(entry("century", "NS Century", List.of("NS CENTURY"), "9116412", true, List.of("273999999")));
        matcher.put(entry("sun", "Sun", List.of("SUN"), null, false, List.of()));
        matcher.put(entry("typo", "Typo", List.of("TYPO"), "9299174", false, List.of()));
    }

    @Test
    void exactImoMatchIsStrongest() {
        List<SanctionsMatch> m = matcher.match(new VesselIdentity("273337270", "9299173", "TOTALLY DIFFERENT"));
        assertEquals(1, m.size());
        assertEquals("veles", m.getFirst().entityId());
        assertEquals(MatchMethod.IMO, m.getFirst().method());
        assertEquals(0.95, m.getFirst().confidence());
    }

    @Test
    void vesselImoFailingCheckDigitIsNotUsed() {
        assertTrue(matcher.match(new VesselIdentity("273000001", "9299174", "OTHER")).isEmpty());
        assertTrue(matcher.match(new VesselIdentity("273000001", "9299172", "OTHER")).isEmpty());
    }

    @Test
    void mmsiOnlyMatchHasLowerConfidence() {
        SanctionsMatch m = matcher.match(new VesselIdentity("273999999", null, null)).getFirst();
        assertEquals(MatchMethod.MMSI, m.method());
        assertEquals(0.70, m.confidence());
    }

    @Test
    void nearIdenticalNamesMatchAsPossibleOnly() {
        SanctionsMatch m = matcher.match(new VesselIdentity("111111111", null, "N.S. CENTURY")).getFirst();
        assertEquals("century", m.entityId());
        assertEquals(MatchMethod.NAME, m.method());
        assertFalse(m.method().strong());
    }

    @Test
    void commonShortNameDoesNotMatchLongerName() {
        assertTrue(matcher.match(new VesselIdentity("111111111", null, "SUN STAR")).isEmpty());
        assertTrue(matcher.match(new VesselIdentity("111111111", null, "VELESTA BAY")).isEmpty());
    }

    @Test
    void sharedPrefixAloneIsNotANameMatch() {
        matcher.put(entry("carl", "Carl", List.of("CARL"), null, false, List.of()));
        matcher.put(entry("pacificos", "Pacificos", List.of("PACIFICOS"), null, false, List.of()));
        assertTrue(matcher.match(new VesselIdentity("111111111", null, "CAROLA")).isEmpty());
        assertTrue(matcher.match(new VesselIdentity("111111111", null, "PACIFIC MOON")).isEmpty());
    }

    @Test
    void oneMatchPerEntryWithStrongestMethod() {
        List<SanctionsMatch> m = matcher.match(new VesselIdentity("273999999", "9116412", "NS CENTURY"));
        assertEquals(1, m.size());
        assertEquals(MatchMethod.IMO, m.getFirst().method());
    }

    @Test
    void removedEntryNoLongerMatches() {
        matcher.remove("veles");
        assertTrue(matcher.match(new VesselIdentity("273337270", "9299173", "VELES")).isEmpty());
        assertEquals(3, matcher.size());
    }

    @Test
    void replacingEntryReindexesIt() {
        matcher.put(entry("veles", "Veles", List.of("VELES"), "9368235", true, List.of()));
        assertTrue(matcher.match(new VesselIdentity("1", "9299173", null)).isEmpty());
        assertEquals("veles", matcher.match(new VesselIdentity("1", "9368235", null)).getFirst().entityId());
    }

    private static SanctionsEntry entry(String id, String name, List<String> normalized, String imo, boolean imoValid, List<String> mmsis) {
        return new SanctionsEntry(id, name, List.of(), normalized, imo, imoValid, mmsis, "ru",
                List.of("sanction"), List.of("eu_fsf"), "https://example.org/" + id);
    }
}
