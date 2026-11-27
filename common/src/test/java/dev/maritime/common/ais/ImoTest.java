package dev.maritime.common.ais;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ImoTest {

    @Test
    void normalizesCommonForms() {
        assertEquals("9543756", Imo.normalize("IMO9543756"));
        assertEquals("9543756", Imo.normalize("IMO 9543756"));
        assertEquals("9543756", Imo.normalize("9543756"));
        assertNull(Imo.normalize("IMO954375"));
        assertNull(Imo.normalize(""));
        assertNull(Imo.normalize(null));
    }

    @Test
    void validatesCheckDigit() {
        assertTrue(Imo.isValid("9543756"));
        assertTrue(Imo.isValid("9074729"));
        assertFalse(Imo.isValid("9543757"));
        assertFalse(Imo.isValid("954375"));
        assertFalse(Imo.isValid(null));
    }
}
