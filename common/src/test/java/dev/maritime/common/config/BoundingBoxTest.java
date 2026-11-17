package dev.maritime.common.config;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class BoundingBoxTest {

    private final BoundingBox gulf = new BoundingBox(59.0, 22.5, 60.8, 30.5);

    @ParameterizedTest(name = "({0}, {1}) inside = {2}")
    @CsvSource({
            "60.0,    25.0,     true",
            "59.0,    25.0,     true",
            "60.8,    25.0,     true",
            "60.0,    22.5,     true",
            "60.0,    30.5,     true",
            "59.0,    22.5,     true",
            "60.8,    30.5,     true",
            "58.9999, 25.0,     false",
            "60.8001, 25.0,     false",
            "60.0,    22.4999,  false",
            "60.0,    30.5001,  false",
            "58.9999, 22.4999,  false",
            "91.0,    181.0,    false",
    })
    void contains(double lat, double lon, boolean expected) {
        assertEquals(expected, gulf.contains(lat, lon));
    }

    @Test
    void minGreaterThanMaxIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> new BoundingBox(60.8, 22.5, 59.0, 30.5));
        assertThrows(IllegalArgumentException.class, () -> new BoundingBox(59.0, 30.5, 60.8, 22.5));
    }

    @Test
    void outOfRangeCoordinatesAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> new BoundingBox(-91, 0, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> new BoundingBox(0, 0, 0, 181));
    }
}
