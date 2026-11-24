package dev.maritime.common.ais;

/** A position joined with the vessel's latest static info. Static fields are null until metadata arrives. */
public record EnrichedPosition(
        Position position,
        String name,
        String callSign,
        String imo,
        Integer shipType,
        Double lengthM,
        Long staticEventTimeMs) {

    public static EnrichedPosition of(Position p, StaticInfo s) {
        if (s == null) {
            return new EnrichedPosition(p, null, null, null, null, null, null);
        }
        return new EnrichedPosition(p, s.name(), s.callSign(), s.imo(), s.shipType(), s.lengthM(), s.eventTimeMs());
    }
}
