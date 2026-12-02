package dev.maritime.common.ais;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class FlagsTest {

    @Test
    void mapsMidToCountry() {
        assertEquals("Finland", Flags.fromMmsi("230123456"));
        assertEquals("Russian Federation", Flags.fromMmsi("273129920"));
        assertEquals("Sierra Leone", Flags.fromMmsi("667002357"));
    }

    @Test
    void unknownOrMalformedMmsiHasNoFlag() {
        assertNull(Flags.fromMmsi("111230123"));
        assertNull(Flags.fromMmsi("23012345"));
        assertNull(Flags.fromMmsi(null));
    }
}
