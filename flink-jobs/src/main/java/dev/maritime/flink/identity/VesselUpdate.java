package dev.maritime.flink.identity;

import dev.maritime.common.ontology.Vessel;

/** A Vessel to publish under vesselId, or a tombstone for vesselId when vessel is null. */
public record VesselUpdate(String vesselId, Vessel vessel, long timestampMs) {}
