package dev.maritime.api.live;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.time.Clock;

/** Wires the live view: state, Kafka tail and stream. The Kafka tail is skipped in tests. */
@Configuration
@EnableScheduling
@EnableConfigurationProperties(LiveProperties.class)
public class LiveConfig {

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    LiveState liveState(Clock clock, LiveProperties props) {
        return new LiveState(clock, props.positionWindow(), props.trackWindow());
    }

    @Bean
    LiveStream liveStream(LiveState state) {
        return new LiveStream(state);
    }

    @Bean
    @Profile("!test")
    KafkaTail kafkaTail(LiveState state, LiveProperties props, Clock clock) {
        return new KafkaTail(state, props, clock);
    }
}
