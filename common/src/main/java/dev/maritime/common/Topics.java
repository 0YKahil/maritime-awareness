package dev.maritime.common;

/** Kafka topic names used across the project. */
public final class Topics {

    public static final String RAW = "ais.raw";
    public static final String HEARTBEAT = "ais.ingest.heartbeat";
    public static final String POSITIONS_CLEAN = "ais.positions.clean";
    public static final String STATIC_CLEAN = "ais.static.clean";
    public static final String QUARANTINE = "ais.quarantine";
    public static final String POSITIONS_ENRICHED = "ais.positions.enriched";
    public static final String EVENTS = "events";
    public static final String REF_SANCTIONS = "ref.sanctions";
    public static final String ONTOLOGY_VESSELS = "ontology.vessels";
    public static final String ONTOLOGY_IDENTITY = "ontology.identity";

    private Topics() {}
}
