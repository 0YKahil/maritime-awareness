package dev.maritime.api.live;

import java.util.List;

/** Recent positions per vessel for replay. Each point is [timeMs, lat, lon, cogDeg, headingDeg, sogKn]; the last three may be null. */
public record Tracks(long fromMs, long toMs, List<Track> tracks) {

    public record Track(String mmsi, List<List<Object>> points) {}
}
