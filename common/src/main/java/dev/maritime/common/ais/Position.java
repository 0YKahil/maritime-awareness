package dev.maritime.common.ais;

/** A cleaned position report. Unknown values are null. */
public record Position(
        String mmsi,
        long eventTimeMs,
        long receivedAtMs,
        double lat,
        double lon,
        Double sogKn,
        Double cogDeg,
        Integer headingDeg,
        Integer navStat,
        Integer rot,
        Boolean posAcc,
        RawRef rawRef) implements CleanResult {}
