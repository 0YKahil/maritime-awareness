package dev.maritime.api.live;

import dev.maritime.common.Heartbeat;
import dev.maritime.common.ais.EnrichedPosition;
import dev.maritime.common.event.Event;
import dev.maritime.common.ontology.IdentityObservation;
import dev.maritime.common.ontology.Vessel;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** In-memory view of the pipeline output that the map reads from. All methods are synchronized; the volume is small. */
public class LiveState {

    static final int MAX_EVENTS = 500;
    static final Duration STALE_AFTER = Duration.ofSeconds(60);
    static final Duration HEARTBEAT_MISSING_AFTER = Duration.ofSeconds(45);
    private static final long DAY_MS = Duration.ofDays(1).toMillis();
    private static final Duration RATE_WINDOW = Duration.ofSeconds(60);
    static final long TRACK_STEP_MS = 30_000;

    private record TrackPoint(long t, double lat, double lon, Double cog, Integer heading, Double sog) {}

    private final Clock clock;
    private final Duration positionWindow;
    private final Duration trackWindow;

    private final Map<String, EnrichedPosition> positions = new HashMap<>();
    private final Map<String, Deque<TrackPoint>> tracks = new HashMap<>();
    private final Map<String, Vessel> vesselsByMmsi = new HashMap<>();
    private final Map<String, Map<String, IdentityObservation>> identityByMmsi = new HashMap<>();
    private final Map<String, Event> eventsById = new LinkedHashMap<>();
    private final Deque<Long> receiveTimes = new ArrayDeque<>();

    private final Set<String> changed = new HashSet<>();
    private final Set<String> removed = new HashSet<>();
    private final List<Event> newEvents = new ArrayList<>();

    private Heartbeat lastHeartbeat;
    private boolean kafkaConnected;
    private String kafkaError;

    public LiveState(Clock clock, Duration positionWindow, Duration trackWindow) {
        this.clock = clock;
        this.positionWindow = positionWindow;
        this.trackWindow = trackWindow;
    }

    public synchronized void onPosition(EnrichedPosition e) {
        String mmsi = e.position().mmsi();
        EnrichedPosition current = positions.get(mmsi);
        if (e.position().eventTimeMs() < clock.millis() - positionWindow.toMillis()) {
            recordTrack(mmsi, e);
            return;
        }
        if (current == null || e.position().eventTimeMs() >= current.position().eventTimeMs()) {
            positions.put(mmsi, e);
            changed.add(mmsi);
            removed.remove(mmsi);
        }
        recordTrack(mmsi, e);
        long now = clock.millis();
        if (now - e.position().receivedAtMs() < RATE_WINDOW.toMillis()) {
            receiveTimes.addLast(e.position().receivedAtMs());
        }
    }

    public synchronized void onVessel(String vesselId, Vessel vessel) {
        if (vessel == null) {
            vesselsByMmsi.values().removeIf(v -> v.vesselId().equals(vesselId));
            return;
        }
        vesselsByMmsi.put(vessel.mmsi(), vessel);
        if (positions.containsKey(vessel.mmsi())) {
            changed.add(vessel.mmsi());
        }
    }

    public synchronized void onIdentity(IdentityObservation o) {
        identityByMmsi.computeIfAbsent(o.mmsi(), k -> new LinkedHashMap<>()).put(o.field() + ":" + o.value(), o);
    }

    public synchronized void onEvent(Event e) {
        boolean isNew = !eventsById.containsKey(e.eventId());
        eventsById.remove(e.eventId());
        eventsById.put(e.eventId(), e);
        if (eventsById.size() > MAX_EVENTS) {
            eventsById.remove(eventsById.keySet().iterator().next());
        }
        newEvents.removeIf(x -> x.eventId().equals(e.eventId()));
        newEvents.add(e);
        if (isNew && positions.containsKey(e.mmsi())) {
            changed.add(e.mmsi());
        }
    }

    public synchronized void onHeartbeat(Heartbeat h) {
        lastHeartbeat = h;
    }

    public synchronized void setKafka(boolean connected, String error) {
        kafkaConnected = connected;
        kafkaError = error;
    }

    public synchronized Snapshot snapshot() {
        prune();
        return new Snapshot(liveVessels(positions.keySet()), recentEvents(), stats());
    }

    /** Changes since the previous call, for the live stream. */
    public synchronized LiveUpdate drainUpdate() {
        prune();
        LiveUpdate update = new LiveUpdate(liveVessels(changed), List.copyOf(removed), sortedByTime(newEvents), stats());
        changed.clear();
        removed.clear();
        newEvents.clear();
        return update;
    }

    private void recordTrack(String mmsi, EnrichedPosition e) {
        var p = e.position();
        Deque<TrackPoint> track = tracks.computeIfAbsent(mmsi, k -> new ArrayDeque<>());
        if (track.isEmpty() || p.eventTimeMs() - track.peekLast().t() >= TRACK_STEP_MS) {
            track.addLast(new TrackPoint(p.eventTimeMs(), p.lat(), p.lon(), p.cogDeg(), p.headingDeg(), p.sogKn()));
        }
    }

    public synchronized Tracks tracks() {
        prune();
        long now = clock.millis();
        List<Tracks.Track> result = new ArrayList<>();
        tracks.forEach((mmsi, points) -> {
            if (points.isEmpty()) {
                return;
            }
            List<List<Object>> out = new ArrayList<>(points.size());
            for (TrackPoint tp : points) {
                out.add(java.util.Arrays.asList(tp.t(), round(tp.lat()), round(tp.lon()), tp.cog(), tp.heading(), tp.sog()));
            }
            result.add(new Tracks.Track(mmsi, out));
        });
        result.sort(Comparator.comparing(Tracks.Track::mmsi));
        return new Tracks(now - trackWindow.toMillis(), now, result);
    }

    private static double round(double v) {
        return Math.round(v * 100_000) / 100_000.0;
    }

    public synchronized VesselDetail detail(String mmsi) {
        if (!positions.containsKey(mmsi)) {
            return null;
        }
        List<IdentityObservation> history = new ArrayList<>(identityByMmsi.getOrDefault(mmsi, Map.of()).values());
        history.sort(Comparator.comparing(IdentityObservation::field).thenComparing(IdentityObservation::firstSeenMs));
        List<Event> events = eventsById.values().stream().filter(e -> mmsi.equals(e.mmsi())).toList();
        List<Map<String, Object>> matches = latestSanctionsMatches(events);
        Vessel v = vesselsByMmsi.get(mmsi);
        List<String> confirmedIds = matches.stream().map(m -> String.valueOf(m.get("entityId"))).toList();
        List<String> possible = v == null ? List.of()
                : v.matchedEntityIds().stream().filter(id -> !confirmedIds.contains(id)).toList();
        return new VesselDetail(toLive(mmsi), history, matches, possible, sortedByTime(events).reversed());
    }

    private LiveStats stats() {
        long now = clock.millis();
        while (!receiveTimes.isEmpty() && now - receiveTimes.peekFirst() > RATE_WINDOW.toMillis()) {
            receiveTimes.removeFirst();
        }
        List<LiveVessel> all = liveVessels(positions.keySet());
        int sanctioned = (int) all.stream().filter(v -> v.status() == LiveVessel.ListingStatus.SANCTIONED).count();
        int shadow = (int) all.stream().filter(v -> v.status() == LiveVessel.ListingStatus.SHADOW_FLEET).count();
        int gaps = (int) eventsById.values().stream().filter(e -> e.type().equals("AIS_GAP") && now - e.startMs() < DAY_MS).count();
        int idChanges = (int) eventsById.values().stream().filter(e -> e.type().equals("IDENTITY_CHANGE") && now - e.startMs() < DAY_MS).count();
        double rate = receiveTimes.size() / (double) RATE_WINDOW.toSeconds();
        return new LiveStats(all.size(), Math.round(rate * 10) / 10.0, sanctioned, shadow, gaps, idChanges, feed(now));
    }

    private FeedStatus feed(long now) {
        if (!kafkaConnected) {
            return new FeedStatus(kafkaError == null ? FeedStatus.State.STARTING : FeedStatus.State.KAFKA_UNREACHABLE, null, kafkaError);
        }
        if (lastHeartbeat == null || now - lastHeartbeat.sentAtMs() > HEARTBEAT_MISSING_AFTER.toMillis()) {
            Long age = lastHeartbeat == null ? null : (now - lastHeartbeat.sentAtMs()) / 1000;
            return new FeedStatus(FeedStatus.State.INGESTOR_DOWN, age, "No heartbeat from the ingestor");
        }
        Long lastMessage = lastHeartbeat.lastMessageAtMs();
        long age = lastMessage == null ? Long.MAX_VALUE : (now - lastMessage) / 1000;
        if (!lastHeartbeat.connected() || age > STALE_AFTER.toSeconds()) {
            return new FeedStatus(FeedStatus.State.STALE, lastMessage == null ? null : age, "Ingestor is running but not receiving AIS");
        }
        return new FeedStatus(FeedStatus.State.LIVE, age, null);
    }

    private void prune() {
        long cutoff = clock.millis() - positionWindow.toMillis();
        long trackCutoff = clock.millis() - trackWindow.toMillis();
        tracks.values().forEach(t -> {
            while (!t.isEmpty() && t.peekFirst().t() < trackCutoff) {
                t.removeFirst();
            }
        });
        tracks.values().removeIf(Deque::isEmpty);
        positions.entrySet().removeIf(e -> {
            boolean old = e.getValue().position().eventTimeMs() < cutoff;
            if (old) {
                removed.add(e.getKey());
                changed.remove(e.getKey());
            }
            return old;
        });
    }

    private List<LiveVessel> liveVessels(Set<String> mmsis) {
        return mmsis.stream().filter(positions::containsKey).sorted().map(this::toLive).toList();
    }

    private LiveVessel toLive(String mmsi) {
        EnrichedPosition e = positions.get(mmsi);
        var p = e.position();
        Vessel v = vesselsByMmsi.get(mmsi);
        LiveVessel.ListingStatus status = v == null ? LiveVessel.ListingStatus.NONE
                : v.sanctioned() ? LiveVessel.ListingStatus.SANCTIONED
                : v.shadowFleet() ? LiveVessel.ListingStatus.SHADOW_FLEET
                : LiveVessel.ListingStatus.NONE;
        int possible = v == null || status != LiveVessel.ListingStatus.NONE ? 0 : v.matchedEntityIds().size();
        return new LiveVessel(mmsi, v == null ? null : v.vesselId(),
                e.name(), e.imo(), e.callSign(), e.shipType(), v == null ? null : v.flag(), e.lengthM(),
                p.lat(), p.lon(), p.sogKn(), p.cogDeg(), p.headingDeg(), p.navStat(), p.eventTimeMs(), status, possible);
    }

    private List<Event> recentEvents() {
        return sortedByTime(eventsById.values()).reversed();
    }

    private static List<Event> sortedByTime(Collection<Event> events) {
        return events.stream().sorted(Comparator.comparingLong(LiveState::eventTime)).toList();
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> latestSanctionsMatches(List<Event> events) {
        return events.stream()
                .filter(e -> e.type().equals("SANCTIONED_VESSEL_SEEN") || e.type().equals("SHADOW_FLEET_VESSEL_SEEN"))
                .max(Comparator.comparingLong(Event::startMs))
                .map(e -> (List<Map<String, Object>>) e.details().getOrDefault("matches", List.of()))
                .orElse(List.of());
    }

    private static long eventTime(Event e) {
        return e.endMs() == null ? e.startMs() : e.endMs();
    }
}
