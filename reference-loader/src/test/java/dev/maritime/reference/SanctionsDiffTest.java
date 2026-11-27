package dev.maritime.reference;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SanctionsDiffTest {

    @Test
    void writesOnlyChangesAndTombstonesRemovedKeys() {
        var diff = SanctionsDiff.between(
                Map.of("a", "1", "b", "2", "c", "3"),
                Map.of("a", "1", "b", "22", "d", "4"));
        assertEquals(Map.of("b", "22", "d", "4"), diff.upserts());
        assertEquals(List.of("c"), diff.deletes());
        assertEquals(1, diff.unchanged());
    }

    @Test
    void secondRunWithSameDataWritesNothing() {
        var data = Map.of("a", "1", "b", "2");
        var diff = SanctionsDiff.between(data, data);
        assertEquals(Map.of(), diff.upserts());
        assertEquals(List.of(), diff.deletes());
    }
}
