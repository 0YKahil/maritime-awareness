package dev.maritime.ingestor;

import dev.maritime.common.RawEnvelope;
import dev.maritime.common.RawEnvelope.Kind;
import dev.maritime.common.config.BoundingBox;
import dev.maritime.common.config.RegionConfig;
import dev.maritime.ingestor.RegionFilter.Verdict;
import org.junit.jupiter.api.Test;

import java.time.ZoneOffset;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RegionFilterTest {

    static final RegionConfig GULF = new RegionConfig("gulf-of-finland", "Gulf of Finland",
            List.of(new BoundingBox(59.0, 22.5, 60.8, 30.5)), 7, 5, ZoneOffset.UTC);

    private final RegionFilter filter = new RegionFilter(GULF);

    @Test
    void keepsLocationInsideRegion() {
        assertEquals(Verdict.KEEP, filter.check(location("{\"time\":1,\"lat\":60.1,\"lon\":24.9,\"sog\":10.2}")));
    }

    @Test
    void dropsLocationOutsideRegion() {
        assertEquals(Verdict.OUTSIDE_REGION, filter.check(location("{\"lat\":65.0,\"lon\":25.0}")));
    }

    @Test
    void notAvailablePositionIsOutsideRegion() {
        assertEquals(Verdict.OUTSIDE_REGION, filter.check(location("{\"lat\":91,\"lon\":181}")));
    }

    @Test
    void fieldOrderDoesNotMatter() {
        assertEquals(Verdict.KEEP, filter.check(location("{\"lon\":24.9,\"nested\":{\"lat\":0},\"lat\":60.1}")));
    }

    @Test
    void locationWithoutPositionIsKeptAsNoPosition() {
        assertEquals(Verdict.NO_POSITION, filter.check(location("{\"time\":1,\"sog\":10.2}")));
        assertEquals(Verdict.NO_POSITION, filter.check(location("{\"lat\":null,\"lon\":24.9}")));
        assertEquals(Verdict.NO_POSITION, filter.check(location("not json")));
    }

    @Test
    void metadataIsAlwaysKept() {
        var metadata = new RawEnvelope("digitraffic", "vessels-v2/1/metadata", "1", Kind.METADATA, 0, "{\"name\":\"X\"}");
        assertEquals(Verdict.KEEP, filter.check(metadata));
    }

    static RawEnvelope location(String payload) {
        return new RawEnvelope("digitraffic", "vessels-v2/230123456/location", "230123456", Kind.LOCATION, 1_000, payload);
    }
}
