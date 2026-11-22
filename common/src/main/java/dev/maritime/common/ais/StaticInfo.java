package dev.maritime.common.ais;

/** Cleaned static and voyage data. Unknown values are null. */
public record StaticInfo(
        String mmsi,
        long eventTimeMs,
        long receivedAtMs,
        String name,
        String callSign,
        String imo,
        Integer shipType,
        String destination,
        Eta eta,
        Double draughtM,
        Double lengthM,
        Double beamM,
        RawRef rawRef) implements CleanResult {}
