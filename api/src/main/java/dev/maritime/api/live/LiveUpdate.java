package dev.maritime.api.live;

import dev.maritime.common.event.Event;

import java.util.List;

/** One tick of the live stream: vessels that changed, vessels that went out of the window, new events and fresh stats. */
public record LiveUpdate(List<LiveVessel> vessels, List<String> removed, List<Event> events, LiveStats stats) {}
