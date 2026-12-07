package dev.maritime.api.live;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/** Kafka address and how far back the live map shows positions. */
@ConfigurationProperties("maritime")
public record LiveProperties(String bootstrapServers, Duration positionWindow) {}
