package dev.maritime.api.live;

import dev.maritime.common.event.Event;
import dev.maritime.common.ontology.IdentityObservation;

import java.util.List;
import java.util.Map;

/** A vessel with its identity history, confirmed sanctions matches and recent events. */
public record VesselDetail(
        LiveVessel vessel,
        List<IdentityObservation> identityHistory,
        List<Map<String, Object>> sanctionsMatches,
        List<String> possibleMatchIds,
        List<Event> events) {}
