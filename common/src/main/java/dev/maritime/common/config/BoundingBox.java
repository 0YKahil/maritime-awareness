package dev.maritime.common.config;

import java.io.Serializable;

/** Lat/lon rectangle, edges inclusive. */
public record BoundingBox(double minLat, double minLon, double maxLat, double maxLon) implements Serializable {

    private static final double KM_PER_DEG_LAT = 111.2;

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

    public double distanceToEdgeKm(double lat, double lon) {
        double kmPerDegLon = KM_PER_DEG_LAT * Math.cos(Math.toRadians(lat));
        double toLatEdge = Math.min(lat - minLat, maxLat - lat) * KM_PER_DEG_LAT;
        double toLonEdge = Math.min(lon - minLon, maxLon - lon) * kmPerDegLon;
        return Math.min(toLatEdge, toLonEdge);
    }
}
