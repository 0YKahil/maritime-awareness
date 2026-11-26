package dev.maritime.flink.gap;

import dev.maritime.common.config.BoundingBox;
import dev.maritime.common.config.MaritimeConfig;
import dev.maritime.common.config.PipelineConfig;

import java.io.Serializable;
import java.util.List;

/** Gap detection thresholds and region boxes, in a form Flink functions can serialize. */
public record GapSettings(
        long minGapMs,
        double minPriorSpeedKn,
        double edgeMarginKm,
        List<BoundingBox> regionBoxes,
        boolean requireCoverage,
        long windowMs,
        int minVessels,
        double minFraction,
        long slackMs,
        long stateTtlMs) implements Serializable {

    public GapSettings {
        regionBoxes = List.copyOf(regionBoxes);
    }

    public static GapSettings from(MaritimeConfig config) {
        PipelineConfig.AisGap gap = config.pipeline().detectors().aisGap();
        return new GapSettings(gap.minGap().toMillis(), gap.minPriorSpeedKn(), gap.edgeMarginKm(),
                config.region().boundingBoxes(), gap.requireCoverage(), gap.coverageWindow().toMillis(),
                gap.coverageMinVessels(), gap.coverageMinFraction(), gap.decisionSlack().toMillis(),
                config.pipeline().stateTtl().vessel().toMillis());
    }

    public double distanceToRegionEdgeKm(double lat, double lon) {
        return regionBoxes.stream()
                .filter(b -> b.contains(lat, lon))
                .mapToDouble(b -> b.distanceToEdgeKm(lat, lon))
                .max()
                .orElse(0);
    }
}
