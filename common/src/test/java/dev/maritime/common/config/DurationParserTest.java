package dev.maritime.common.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class DurationParserTest {

    @Test
    void parsesShortForms() {
        assertEquals(Duration.ofMillis(500), DurationParser.parse("500ms"));
        assertEquals(Duration.ofSeconds(60), DurationParser.parse("60s"));
        assertEquals(Duration.ofMinutes(2), DurationParser.parse("2m"));
        assertEquals(Duration.ofHours(3), DurationParser.parse("3h"));
        assertEquals(Duration.ofDays(7), DurationParser.parse("7d"));
    }

    @Test
    void parsesIso8601() {
        assertEquals(Duration.ofSeconds(90), DurationParser.parse("PT1M30S"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "60", "s", "1.5h", "-2m", "2 m", "2w"})
    void rejectsInvalid(String text) {
        assertThrows(IllegalArgumentException.class, () -> DurationParser.parse(text));
    }
}
