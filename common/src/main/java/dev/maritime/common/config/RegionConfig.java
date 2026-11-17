package dev.maritime.common.config;

import java.time.ZoneId;
import java.util.List;

public record RegionConfig(
        String id,
        String displayName,
        List<BoundingBox> boundingBoxes,
        int h3Resolution,
        double portRadiusKm,
        ZoneId timezone) {

    public RegionConfig {
        boundingBoxes = List.copyOf(boundingBoxes);
        if (boundingBoxes.isEmpty()) {
            throw new IllegalArgumentException("Region " + id + " has no bounding boxes");
        }
    }

    public boolean contains(double lat, double lon) {
        return boundingBoxes.stream().anyMatch(box -> box.contains(lat, lon));
    }
}
