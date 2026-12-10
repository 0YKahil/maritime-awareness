package dev.maritime.common.config;

import java.time.Duration;

public record PipelineConfig(
        Watermark watermark,
        Vessel vessel,
        Windows windows,
        Detectors detectors,
        Sanctions sanctions,
        StateTtl stateTtl,
        Redis redis) {

    public record Watermark(Duration maxOutOfOrderness, Duration idleTimeout, Duration maxDrift) {}

    public record Vessel(double maxImpliedSpeedKn) {}

    public record Windows(Duration density, Duration allowedLateness) {}

    public record Detectors(AisGap aisGap, Loitering loitering) {}

    public record AisGap(Duration minGap, double minPriorSpeedKn, double edgeMarginKm, boolean requireCoverage,
                         Duration coverageWindow, int coverageMinVessels, double coverageMinFraction, Duration decisionSlack) {}

    public record Loitering(double maxSpeedKn, Duration minDuration, double maxRadiusKm) {}

    public record Sanctions(double nameMatchMinScore) {}

    public record StateTtl(Duration vessel) {}

    public record Redis(Duration vesselTtl, Duration staleCleanupEvery, int eventsStreamMaxLen) {}
}
