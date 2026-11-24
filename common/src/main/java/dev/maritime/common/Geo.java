package dev.maritime.common;

/** Great-circle distances and speeds. */
public final class Geo {

    public static final double EARTH_RADIUS_NM = 3440.065;
    public static final double NM_PER_KM = 1 / 1.852;

    private Geo() {}

    public static double distanceNm(double lat1, double lon1, double lat2, double lon2) {
        double phi1 = Math.toRadians(lat1);
        double phi2 = Math.toRadians(lat2);
        double dPhi = phi2 - phi1;
        double dLambda = Math.toRadians(lon2 - lon1);
        double h = Math.pow(Math.sin(dPhi / 2), 2) + Math.cos(phi1) * Math.cos(phi2) * Math.pow(Math.sin(dLambda / 2), 2);
        return 2 * EARTH_RADIUS_NM * Math.asin(Math.min(1, Math.sqrt(h)));
    }

    /** Knots needed to cover the distance in the time; infinite when no time passed but the position moved. */
    public static double impliedSpeedKn(double lat1, double lon1, long t1Ms, double lat2, double lon2, long t2Ms) {
        double nm = distanceNm(lat1, lon1, lat2, lon2);
        double hours = Math.abs(t2Ms - t1Ms) / 3_600_000.0;
        if (hours == 0) {
            return nm == 0 ? 0 : Double.POSITIVE_INFINITY;
        }
        return nm / hours;
    }
}
