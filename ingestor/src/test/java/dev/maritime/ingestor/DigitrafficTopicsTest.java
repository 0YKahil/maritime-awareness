package dev.maritime.ingestor;

import dev.maritime.common.RawEnvelope.Kind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DigitrafficTopicsTest {

    @Test
    void parsesLocation() {
        assertEquals(new DigitrafficTopics.Parsed("230123456", Kind.LOCATION),
                DigitrafficTopics.parse("vessels-v2/230123456/location").orElseThrow());
    }

    @Test
    void parsesLocationsPlural() {
        assertEquals(Kind.LOCATION, DigitrafficTopics.parse("vessels-v2/230123456/locations").orElseThrow().kind());
    }

    @Test
    void parsesMetadata() {
        assertEquals(new DigitrafficTopics.Parsed("273456789", Kind.METADATA),
                DigitrafficTopics.parse("vessels-v2/273456789/metadata").orElseThrow());
    }

    @Test
    void keepsLeadingZerosInMmsi() {
        assertEquals("002300123", DigitrafficTopics.parse("vessels-v2/002300123/location").orElseThrow().mmsi());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "vessels-v2/status",
            "vessels-v2/230123456/unknown",
            "vessels-v2/not-a-number/location",
            "vessels-v2/1234567890/location",
            "vessels/230123456/location",
            "vessels-v2/230123456/location/extra",
    })
    void rejectsOtherTopics(String topic) {
        assertTrue(DigitrafficTopics.parse(topic).isEmpty());
    }
}
