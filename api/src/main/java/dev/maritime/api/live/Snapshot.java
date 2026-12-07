package dev.maritime.api.live;

import dev.maritime.common.event.Event;

import java.util.List;

/** Everything the page needs on load. */
public record Snapshot(List<LiveVessel> vessels, List<Event> events, LiveStats stats) {}
