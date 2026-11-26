package dev.maritime.flink.gap;

/** An open gap that passed the coverage check. */
public record ConfirmedGap(GapSignal open, int coveredWindows, int totalWindows) {

    public double coverage() {
        return totalWindows == 0 ? 0 : (double) coveredWindows / totalWindows;
    }
}
