package dev.maritime.api.live;

/** Headline numbers for the side panel. */
public record LiveStats(
        int vesselsTracked,
        double messagesPerSecond,
        int sanctionedInView,
        int shadowFleetInView,
        int gapsLast24h,
        int identityChangesLast24h,
        FeedStatus feed) {}
