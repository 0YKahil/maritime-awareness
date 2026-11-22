package dev.maritime.common.ais;

import dev.maritime.common.JsonCodec;
import dev.maritime.common.RawEnvelope;
import dev.maritime.common.RawEnvelope.Kind;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;

class AisCleanerTest {

    private static final long RECEIVED = 1_733_490_000_500L;
    private static final RawRef REF = new RawRef("ais.raw", 2, 42);

    private final AisCleaner cleaner = new AisCleaner();
    private final JsonCodec codec = new JsonCodec();

    @Test
    void cleansRealDigitrafficLocation() {
        var p = position("""
                {
                  "cog" : 258.0,
                  "heading" : 257,
                  "lat" : 59.835773,
                  "lon" : 24.902222,
                  "navStat" : 0,
                  "posAcc" : false,
                  "raim" : false,
                  "rot" : 3,
                  "sog" : 11.9,
                  "time" : 1733490000
                }""");

        assertEquals(new Position("230123456", 1_733_490_000_000L, RECEIVED, 59.835773, 24.902222,
                11.9, 258.0, 257, 0, 3, false, REF), p);
    }

    @Test
    void notAvailableValuesBecomeNull() {
        var p = position("{\"time\":1733490000,\"lat\":59.9,\"lon\":24.9,\"sog\":102.3,\"cog\":360,\"heading\":511,\"navStat\":15,\"rot\":-128}");

        assertNull(p.sogKn());
        assertNull(p.cogDeg());
        assertNull(p.headingDeg());
        assertNull(p.navStat());
        assertNull(p.rot());
    }

    @Test
    void zeroSpeedIsKept() {
        assertEquals(0.0, position("{\"time\":1733490000,\"lat\":59.9,\"lon\":24.9,\"sog\":0.0,\"heading\":511}").sogKn());
    }

    @Test
    void positionNotAvailableIsQuarantined() {
        assertReason(QuarantineReason.POSITION_NOT_AVAILABLE, location("{\"time\":1733490000,\"lat\":91,\"lon\":181,\"sog\":102.3,\"heading\":511}"));
    }

    @Test
    void outOfRangeCoordinatesAreQuarantined() {
        assertReason(QuarantineReason.LAT_OUT_OF_RANGE, location("{\"time\":1733490000,\"lat\":95.5,\"lon\":24.9}"));
        assertReason(QuarantineReason.LON_OUT_OF_RANGE, location("{\"time\":1733490000,\"lat\":59.9,\"lon\":-190}"));
    }

    @Test
    void wrongTypeIsParseError() {
        assertReason(QuarantineReason.PARSE_ERROR, location("{\"time\":\"oops\",\"lat\":59.9,\"lon\":24.9}"));
    }

    @Test
    void malformedPayloadIsParseError() {
        assertReason(QuarantineReason.PARSE_ERROR, location("{not json"));
    }

    @Test
    void malformedEnvelopeIsParseError() {
        var q = assertInstanceOf(Quarantined.class, cleaner.clean("garbage", REF, 123L));
        assertEquals(QuarantineReason.PARSE_ERROR, q.reason());
        assertEquals(123L, q.receivedAtMs());
        assertEquals("garbage", q.rawPayload());
    }

    @Test
    void missingFieldIsQuarantined() {
        assertReason(QuarantineReason.MISSING_FIELD, location("{\"lat\":59.9,\"lon\":24.9}"));
    }

    @Test
    void invalidMmsiIsQuarantined() {
        var env = new RawEnvelope("digitraffic", "vessels-v2/12345/location", "12345", Kind.LOCATION, RECEIVED,
                "{\"time\":1733490000,\"lat\":59.9,\"lon\":24.9}");
        assertReason(QuarantineReason.INVALID_MMSI, codec.toJson(env));
    }

    @Test
    void futureAndStaleTimestampsAreQuarantined() {
        assertReason(QuarantineReason.FUTURE_TIMESTAMP, location("{\"time\":1733490400,\"lat\":59.9,\"lon\":24.9}"));
        assertReason(QuarantineReason.STALE_TIMESTAMP, location("{\"time\":1733486000,\"lat\":59.9,\"lon\":24.9}"));
        assertInstanceOf(Position.class, cleaner.clean(location("{\"time\":1733486401,\"lat\":59.9,\"lon\":24.9}"), REF, 0));
    }

    @Test
    void cleansDigitrafficMetadataExample() {
        var s = staticInfo("""
                {"timestamp":1733490000123,"destination":"UST LUGA","name":"ARUNA CIHAN",
                 "draught":68,"eta":733376,"posType":15,"refA":160,"refB":33,"refC":20,
                 "refD":12,"callSign":"V7WW7","imo":9543756,"type":70}""");

        assertEquals(new StaticInfo("230123456", 1_733_490_000_123L, RECEIVED, "ARUNA CIHAN", "V7WW7", "9543756", 70,
                "UST LUGA", new Eta(11, 6, 3, 0), 6.8, 193.0, 32.0, REF), s);
    }

    @Test
    void metadataPaddingAndZerosAreNormalized() {
        var s = staticInfo("{\"timestamp\":1733490000123,\"name\":\" aruna   cihan@@@@\",\"destination\":\"@@@@@@@\",\"draught\":0,\"imo\":0,\"type\":0,\"refA\":0,\"refB\":0,\"eta\":1596}");

        assertEquals("ARUNA CIHAN", s.name());
        assertNull(s.destination());
        assertNull(s.draughtM());
        assertNull(s.imo());
        assertNull(s.shipType());
        assertNull(s.lengthM());
        assertNull(s.beamM());
    }

    @Test
    void etaNotAvailableParts() {
        assertEquals(new Eta(null, null, null, null), Eta.decode(24 << 6 | 60));
        assertEquals(new Eta(1, 1, 0, 0), Eta.decode(1 << 16 | 1 << 11));
    }

    private Position position(String payload) {
        return assertInstanceOf(Position.class, cleaner.clean(location(payload), REF, 0));
    }

    private StaticInfo staticInfo(String payload) {
        var env = new RawEnvelope("digitraffic", "vessels-v2/230123456/metadata", "230123456", Kind.METADATA, RECEIVED, payload);
        return assertInstanceOf(StaticInfo.class, cleaner.clean(codec.toJson(env), REF, 0));
    }

    private String location(String payload) {
        return codec.toJson(new RawEnvelope("digitraffic", "vessels-v2/230123456/location", "230123456", Kind.LOCATION, RECEIVED, payload));
    }

    private void assertReason(QuarantineReason expected, String rawValue) {
        var q = assertInstanceOf(Quarantined.class, cleaner.clean(rawValue, REF, 0));
        assertEquals(expected, q.reason(), q.detail());
        assertEquals(REF, q.rawRef());
    }
}
