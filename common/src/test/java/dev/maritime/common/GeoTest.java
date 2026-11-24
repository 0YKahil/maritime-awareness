package dev.maritime.common;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class GeoTest {

    @Test
    void helsinkiToTallinnIsAbout44Nm() {
        assertEquals(44.0, Geo.distanceNm(60.1699, 24.9384, 59.4370, 24.7536), 1.0);
    }

    @Test
    void oneDegreeOfLatitudeIs60Nm() {
        assertEquals(60.0, Geo.distanceNm(59.0, 25.0, 60.0, 25.0), 0.1);
    }

    @Test
    void samePointIsZero() {
        assertEquals(0.0, Geo.distanceNm(60.0, 25.0, 60.0, 25.0));
    }

    @Test
    void impliedSpeed() {
        assertEquals(60.0, Geo.impliedSpeedKn(59.0, 25.0, 0, 60.0, 25.0, 3_600_000), 0.1);
        assertEquals(0.0, Geo.impliedSpeedKn(59.0, 25.0, 1000, 59.0, 25.0, 1000));
        assertEquals(Double.POSITIVE_INFINITY, Geo.impliedSpeedKn(59.0, 25.0, 1000, 59.1, 25.0, 1000));
    }
}
