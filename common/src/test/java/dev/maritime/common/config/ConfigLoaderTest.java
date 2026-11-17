package dev.maritime.common.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.ZoneId;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConfigLoaderTest {
    private static final Path PROJECT_CONFIG = Path.of("..", "config");

    private static final String REGION = """
            region:
              id: test-sea
              displayName: Test Sea
              boundingBoxes:
                - [[10.0, 20.0], [11.0, 21.0]]
              h3Resolution: 7
              portRadiusKm: 5
              timezone: UTC
            """;

    @TempDir
    Path dir;

    @Test
    void loadsGulfOfFinlandFromProjectConfig() {
        MaritimeConfig config = ConfigLoader.load(PROJECT_CONFIG, "gulf-of-finland");

        RegionConfig region = config.region();
        assertEquals("gulf-of-finland", region.id());
        assertEquals(List.of(new BoundingBox(59.0, 22.5, 60.8, 30.5)), region.boundingBoxes());
        assertEquals(7, region.h3Resolution());
        assertEquals(ZoneId.of("Europe/Helsinki"), region.timezone());

        PipelineConfig pipeline = config.pipeline();
        assertEquals(Duration.ofSeconds(60), pipeline.watermark().maxOutOfOrderness());
        assertEquals(Duration.ofHours(2), pipeline.detectors().aisGap().minGap());
        assertTrue(pipeline.detectors().aisGap().requireCoverage());
        assertEquals(Duration.ofDays(7), pipeline.stateTtl().vessel());
        assertEquals(10_000, pipeline.redis().eventsStreamMaxLen());
    }

    @Test
    void regionContainsChecksAllBoxes() throws IOException {
        writeRegion(REGION.replace(
                "- [[10.0, 20.0], [11.0, 21.0]]",
                "- [[10.0, 20.0], [11.0, 21.0]]\n    - [[30.0, 40.0], [31.0, 41.0]]"));
        copyPipeline();

        RegionConfig region = ConfigLoader.load(dir, "test-sea").region();

        assertTrue(region.contains(10.5, 20.5));
        assertTrue(region.contains(30.5, 40.5));
        assertEquals(false, region.contains(20.0, 30.0));
    }

    @Test
    void unknownRegionFailsWithClearMessage() {
        var e = assertThrows(IllegalArgumentException.class, () -> ConfigLoader.load(PROJECT_CONFIG, "atlantis"));
        assertTrue(e.getMessage().contains("atlantis.yaml"), e.getMessage());
    }

    @Test
    void invalidRegionIdIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> ConfigLoader.load(PROJECT_CONFIG, "../pipeline"));
    }

    @Test
    void regionIdMustMatchFileName() throws IOException {
        Files.createDirectories(dir.resolve("regions"));
        Files.writeString(dir.resolve("regions/other-sea.yaml"), REGION);
        copyPipeline();

        assertThrows(IllegalArgumentException.class, () -> ConfigLoader.load(dir, "other-sea"));
    }

    @Test
    void misspelledKeyFails() throws IOException {
        writeRegion(REGION.replace("portRadiusKm", "portRadiusKM"));
        copyPipeline();

        assertThrows(RuntimeException.class, () -> ConfigLoader.load(dir, "test-sea"));
    }

    @Test
    void missingKeyFails() throws IOException {
        writeRegion(REGION.replace("  h3Resolution: 7\n", ""));
        copyPipeline();

        assertThrows(RuntimeException.class, () -> ConfigLoader.load(dir, "test-sea"));
    }

    @Test
    void invalidDurationFails() throws IOException {
        writeRegion(REGION);
        Files.writeString(dir.resolve("pipeline.yaml"),
                Files.readString(PROJECT_CONFIG.resolve("pipeline.yaml")).replace("60s", "sixty"));

        var e = assertThrows(RuntimeException.class, () -> ConfigLoader.load(dir, "test-sea"));
        assertTrue(e.getMessage().contains("sixty"), e.getMessage());
    }

    @Test
    void invertedBoundingBoxFails() throws IOException {
        writeRegion(REGION.replace("[[10.0, 20.0], [11.0, 21.0]]", "[[11.0, 20.0], [10.0, 21.0]]"));
        copyPipeline();

        assertThrows(RuntimeException.class, () -> ConfigLoader.load(dir, "test-sea"));
    }

    private void writeRegion(String yaml) throws IOException {
        Files.createDirectories(dir.resolve("regions"));
        Files.writeString(dir.resolve("regions/test-sea.yaml"), yaml);
    }

    private void copyPipeline() throws IOException {
        Files.copy(PROJECT_CONFIG.resolve("pipeline.yaml"), dir.resolve("pipeline.yaml"));
    }
}
