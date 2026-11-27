package dev.maritime.common.ais;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class VesselNamesTest {

    @Test
    void stripsPrefixesPunctuationAndSpaces() {
        assertEquals("SUN SHIP", VesselNames.normalize("M/T  Sun-Ship "));
        assertEquals("SUN SHIP", VesselNames.normalize("MT SUN SHIP"));
        assertEquals("SUN SHIP", VesselNames.normalize("m.v. sun ship"));
        assertEquals("N S CENTURY", VesselNames.normalize("N.S. Century"));
    }

    @Test
    void keepsNamesThatOnlyLookLikePrefixes() {
        assertEquals("MV", VesselNames.normalize("MV"));
        assertEquals("DHONI", VesselNames.normalize("MS DHONI"));
        assertNull(VesselNames.normalize(" - "));
    }
}
