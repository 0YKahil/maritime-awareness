package dev.maritime.common;

import dev.maritime.common.RawEnvelope.Kind;
import org.junit.jupiter.api.Test;

import java.io.UncheckedIOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JsonCodecTest {

    private final JsonCodec codec = new JsonCodec();

    @Test
    void roundTripPreservesEnvelopeWithQuotesAndUnicode() {
        var original = new RawEnvelope(
                "digitraffic",
                "vessels-v2/230123456/metadata",
                "230123456",
                Kind.METADATA,
                1_733_500_000_123L,
                "{\"name\":\"ÅLANDSFÄRJAN \\\"Пётр\\\" 船\",\"destination\":\"C:\\\\TURKU\",\"draught\":68}");

        assertEquals(original, codec.fromJson(codec.toJson(original)));
    }

    @Test
    void payloadIsStoredAsStringNotNestedObject() {
        var env = new RawEnvelope("digitraffic", "vessels-v2/1/location", "1", Kind.LOCATION, 0, "{\"lat\":60.1}");

        String json = codec.toJson(env);

        assertTrue(json.contains("\"payload\":\"{\\\"lat\\\":60.1}\""), json);
    }

    @Test
    void mmsiWithLeadingZerosIsKept() {
        var env = new RawEnvelope("digitraffic", "vessels-v2/002300123/location", "002300123", Kind.LOCATION, 0, "{}");

        assertEquals("002300123", codec.fromJson(codec.toJson(env)).mmsi());
    }

    @Test
    void statusEnvelopeMayHaveNoMmsi() {
        var env = new RawEnvelope("digitraffic", "vessels-v2/status", null, Kind.STATUS, 0, "{}");

        assertEquals(env, codec.fromJson(codec.toJson(env)));
    }

    @Test
    void heartbeatRoundTrip() {
        var withMessage = new Heartbeat("digitraffic", "abc", 1_000, 10_000, true, 42, 990L);
        var beforeFirstMessage = new Heartbeat("digitraffic", "abc", 1_000, 10_000, false, 0, null);

        assertEquals(withMessage, codec.heartbeatFromJson(codec.toJson(withMessage)));
        assertEquals(beforeFirstMessage, codec.heartbeatFromJson(codec.toJson(beforeFirstMessage)));
    }

    @Test
    void malformedJsonIsRejected() {
        assertThrows(UncheckedIOException.class, () -> codec.fromJson("{not json"));
    }

    @Test
    void locationWithoutMmsiIsRejected() {
        String json = """
                {"source":"digitraffic","mqttTopic":"vessels-v2/1/location","kind":"LOCATION",
                 "receivedAtMs":0,"payload":"{}"}""";

        assertThrows(RuntimeException.class, () -> codec.fromJson(json));
    }
}
