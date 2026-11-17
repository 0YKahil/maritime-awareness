package dev.maritime.common.config;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.ZoneId;
import java.util.regex.Pattern;

/**
 * Reads {@code <configDir>/regions/<regionId>.yaml} and {@code <configDir>/pipeline.yaml}.
 */
public final class ConfigLoader {

    public static final Path DEFAULT_CONFIG_DIR = Path.of("config");

    private static final Pattern REGION_ID = Pattern.compile("[a-z0-9-]+");

    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory())
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .registerModule(new SimpleModule()
                    .addDeserializer(Duration.class, fromString(DurationParser::parse))
                    .addDeserializer(ZoneId.class, fromString(ZoneId::of))
                    .addDeserializer(BoundingBox.class, new BoundingBoxDeserializer()));

    private ConfigLoader() {}

    public static MaritimeConfig load(String regionId) {
        return load(DEFAULT_CONFIG_DIR, regionId);
    }

    public static MaritimeConfig load(Path configDir, String regionId) {
        if (!REGION_ID.matcher(regionId).matches()) {
            throw new IllegalArgumentException("Invalid region id '" + regionId + "': use lowercase letters, digits and dashes");
        }
        RegionConfig region = read(configDir.resolve("regions").resolve(regionId + ".yaml"), RegionFile.class).region();
        if (!region.id().equals(regionId)) {
            throw new IllegalArgumentException(
                    "Region file " + regionId + ".yaml declares id '" + region.id() + "'");
        }
        PipelineConfig pipeline = read(configDir.resolve("pipeline.yaml"), PipelineConfig.class);
        return new MaritimeConfig(region, pipeline);
    }

    private static <T> T read(Path file, Class<T> type) {
        if (!Files.isRegularFile(file)) {
            throw new IllegalArgumentException("Config file not found: " + file.toAbsolutePath());
        }
        try {
            return YAML.readValue(file.toFile(), type);
        } catch (IOException e) {
            throw new UncheckedIOException("Invalid config file " + file + ": " + e.getMessage(), e);
        }
    }

    private record RegionFile(RegionConfig region) {}

    private static <T> JsonDeserializer<T> fromString(java.util.function.Function<String, T> parse) {
        return new JsonDeserializer<>() {
            @Override
            public T deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
                try {
                    return parse.apply(p.getValueAsString());
                } catch (RuntimeException e) {
                    return ctxt.reportInputMismatch(this, "%s", e.getMessage());
                }
            }
        };
    }

    /** YAML form: {@code [[minLat, minLon], [maxLat, maxLon]]}. */
    private static final class BoundingBoxDeserializer extends JsonDeserializer<BoundingBox> {
        @Override
        public BoundingBox deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
            double[][] corners = p.readValueAs(double[][].class);
            if (corners.length != 2 || corners[0].length != 2 || corners[1].length != 2) {
                return ctxt.reportInputMismatch(this, "Bounding box must be [[minLat, minLon], [maxLat, maxLon]]");
            }
            try {
                return new BoundingBox(corners[0][0], corners[0][1], corners[1][0], corners[1][1]);
            } catch (IllegalArgumentException e) {
                return ctxt.reportInputMismatch(this, "%s", e.getMessage());
            }
        }
    }
}
