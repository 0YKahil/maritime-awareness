package dev.maritime.common;

/** Fixed lat/lon grid of roughly 11 km cells, used to group nearby positions. */
public final class Grid {

    public static final double CELL_LAT_DEG = 0.1;
    public static final double CELL_LON_DEG = 0.2;

    private Grid() {}

    public static String cell(double lat, double lon) {
        return (int) Math.floor(lat / CELL_LAT_DEG) + "_" + (int) Math.floor(lon / CELL_LON_DEG);
    }
}
