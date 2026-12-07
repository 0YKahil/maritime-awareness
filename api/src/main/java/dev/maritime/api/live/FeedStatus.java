package dev.maritime.api.live;

/** Health of the data path: Kafka reachable, and whether the ingestor is still receiving AIS. */
public record FeedStatus(State state, Long lastMessageAgeSec, String detail) {

    public enum State { LIVE, STALE, INGESTOR_DOWN, KAFKA_UNREACHABLE, STARTING }
}
