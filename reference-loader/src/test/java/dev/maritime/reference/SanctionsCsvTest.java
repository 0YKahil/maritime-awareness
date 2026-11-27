package dev.maritime.reference;

import dev.maritime.common.sanctions.SanctionsEntry;
import org.junit.jupiter.api.Test;

import java.io.StringReader;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SanctionsCsvTest {

    private static final String CSV = """
            type,caption,imo,risk,countries,flag,mmsi,id,url,datasets,aliases
            VESSEL,MT Sun-Ship,IMO9543756,sanction;mare.shadow,ru,ru,273111111;636222222,os-1,https://x/os-1,eu_fsf;gb_hmt,"Sun;M/V SUN, STAR"
            VESSEL,DETAINED ONLY,IMO9261841,mare.detained;reg.warn,pa,pa,,os-2,https://x/os-2,abuja,
            ORGANIZATION,Some Shipping LLC,,sanction,ru,,,os-3,https://x/os-3,eu_fsf,
            VESSEL,Typo Imo,IMO9543757,mare.shadow,,,12345,os-4,,ua_war_sanctions,
            """;

    @Test
    void keepsOnlySanctionedOrShadowVessels() throws Exception {
        List<SanctionsEntry> entries = SanctionsCsv.read(new StringReader(CSV));
        assertEquals(List.of("os-1", "os-4"), entries.stream().map(SanctionsEntry::entityId).toList());
    }

    @Test
    void parsesMultiValuedFieldsAndNormalizes() throws Exception {
        SanctionsEntry e = SanctionsCsv.read(new StringReader(CSV)).getFirst();
        assertEquals("9543756", e.imo());
        assertTrue(e.imoValid());
        assertEquals(List.of("273111111", "636222222"), e.mmsis());
        assertEquals(List.of("SUN SHIP", "SUN", "SUN STAR"), e.normalizedNames());
        assertTrue(e.sanctioned());
        assertTrue(e.shadowFleet());
    }

    @Test
    void flagsBadImoAndDropsMalformedMmsi() throws Exception {
        SanctionsEntry e = SanctionsCsv.read(new StringReader(CSV)).get(1);
        assertEquals("9543757", e.imo());
        assertFalse(e.imoValid());
        assertEquals(List.of(), e.mmsis());
        assertNull(e.flag());
        assertFalse(e.sanctioned());
    }
}
