package dev.maritime.common.sanctions;

/** How a vessel was matched to a sanctions entry, strongest first. */
public enum MatchMethod {
    IMO(0.95),
    MMSI(0.70),
    NAME(0.40);

    private final double confidence;

    MatchMethod(double confidence) {
        this.confidence = confidence;
    }

    public double confidence() {
        return confidence;
    }

    public boolean strong() {
        return this != NAME;
    }
}
