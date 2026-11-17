package dev.maritime.common.config;

/** Edges are inclusive. Boxes crossing the antimeridian are not supported. */
public record BoundingBox(double minLat, double minLon, double maxLat, double maxLon) {

    public BoundingBox {
        if (minLat < -90 || maxLat > 90 || minLon < -180 || maxLon > 180) {
            throw new IllegalArgumentException("Bounding box outside valid lat/lon range: " + this);
        }
        if (minLat > maxLat || minLon > maxLon) {
            throw new IllegalArgumentException("Bounding box min is greater than max: " + this);
        }
    }

    public boolean contains(double lat, double lon) {
        return lat >= minLat && lat <= maxLat && lon >= minLon && lon <= maxLon;
    }
}
