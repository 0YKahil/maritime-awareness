package dev.maritime.api.live;

/** What the map shows for one vessel: its latest position plus resolved identity and sanctions status. */
public record LiveVessel(
        String mmsi,
        String vesselId,
        String name,
        String imo,
        String callSign,
        Integer shipType,
        String flag,
        Double lengthM,
        double lat,
        double lon,
        Double sogKn,
        Double cogDeg,
        Integer headingDeg,
        Integer navStat,
        long lastSeenMs,
        ListingStatus status,
        int possibleMatches) {

    public enum ListingStatus { SANCTIONED, SHADOW_FLEET, NONE }
}
