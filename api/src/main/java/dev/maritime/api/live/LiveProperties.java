package dev.maritime.api.live;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/** Kafka address, how far back the live map shows positions, and how much track history is kept for replay. */
@ConfigurationProperties("maritime")
public record LiveProperties(String bootstrapServers, Duration positionWindow, Duration trackWindow) {}
