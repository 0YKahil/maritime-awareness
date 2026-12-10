package dev.maritime.flink.vessel;

import dev.maritime.common.Grid;
import dev.maritime.common.Topics;
import dev.maritime.common.ais.EnrichedPosition;
import dev.maritime.common.ais.Position;
import dev.maritime.common.ais.Quarantined;
import dev.maritime.common.ais.StaticInfo;
import dev.maritime.common.config.ConfigLoader;
import dev.maritime.common.config.MaritimeConfig;
import dev.maritime.common.event.Event;
import dev.maritime.flink.gap.CellPing;
import dev.maritime.flink.gap.CoverageCheckFunction;
import dev.maritime.flink.gap.GapSettings;
import dev.maritime.flink.JobArgs;
import dev.maritime.flink.kafka.EventTime;
import dev.maritime.common.ontology.IdentityObservation;
import dev.maritime.flink.identity.IdentityFunction;
import dev.maritime.flink.identity.ImoIdentityFunction;
import dev.maritime.flink.identity.ImoObservation;
import dev.maritime.flink.identity.VesselUpdate;
import dev.maritime.flink.kafka.JsonRecordSerializer;
import dev.maritime.flink.kafka.KafkaIO;
import dev.maritime.flink.kafka.NoEventTime;
import dev.maritime.flink.kafka.ParseJson;
import dev.maritime.flink.sanctions.SanctionsFunction;
import dev.maritime.flink.sanctions.SanctionsUpdate;
import dev.maritime.flink.sanctions.SanctionsUpdateDeserializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.nio.file.Path;
import java.time.Duration;

/** Per-vessel state, position/static join, AIS gap detection, sanctions matching and identity resolution. */
public final class VesselJob {

    public static void main(String[] argv) throws Exception {
        var args = JobArgs.parse(argv);
        String bootstrap = args.bootstrapServers();
        String groupId = args.get("group-id", "vessel-job");
        MaritimeConfig config = ConfigLoader.load(Path.of(args.get("config-dir", "config")), args.get("region", "gulf-of-finland"));
        GapSettings gaps = GapSettings.from(config);
        var wm = config.pipeline().watermark();
        var watermarks = EventTime.fromKafkaTimestamp(wm.maxOutOfOrderness(), wm.idleTimeout(), "vessel-inputs", wm.maxDrift());

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(30_000);

        DataStream<Position> positions = env
                .fromSource(KafkaIO.source(bootstrap, groupId, Topics.POSITIONS_CLEAN), watermarks, Topics.POSITIONS_CLEAN)
                .uid("positions-source")
                .flatMap(new ParseJson<>(Position.class)).returns(Position.class)
                .uid("parse-positions").name("parse positions");
        DataStream<StaticInfo> statics = env
                .fromSource(KafkaIO.source(bootstrap, groupId, Topics.STATIC_CLEAN), watermarks, Topics.STATIC_CLEAN)
                .uid("static-source")
                .flatMap(new ParseJson<>(StaticInfo.class)).returns(StaticInfo.class)
                .uid("parse-static").name("parse static");

        SingleOutputStreamOperator<EnrichedPosition> enriched = positions.keyBy(Position::mmsi)
                .connect(statics.keyBy(StaticInfo::mmsi))
                .process(new VesselStateFunction(config.pipeline().vessel().maxImpliedSpeedKn(), config.pipeline().stateTtl().vessel(), gaps))
                .uid("vessel-state").name("vessel state");

        enriched.sinkTo(KafkaIO.<EnrichedPosition>jsonSink(bootstrap, Topics.POSITIONS_ENRICHED,
                        e -> e.position().mmsi(), e -> e.position().eventTimeMs()))
                .uid("enriched-sink").name(Topics.POSITIONS_ENRICHED);
        enriched.getSideOutput(VesselStateFunction.QUARANTINE)
                .sinkTo(KafkaIO.<Quarantined>jsonSink(bootstrap, Topics.QUARANTINE, Quarantined::mmsi, Quarantined::receivedAtMs))
                .uid("vessel-quarantine-sink").name(Topics.QUARANTINE);

        DataStream<CellPing> pings = enriched
                .map(e -> new CellPing(Grid.cell(e.position().lat(), e.position().lon()), e.position().mmsi(), e.position().eventTimeMs()))
                .returns(CellPing.class)
                .uid("cell-pings").name("cell pings");
        DataStream<Event> gapEvents = pings.keyBy(CellPing::cell)
                .connect(enriched.getSideOutput(VesselStateFunction.GAPS).keyBy(s -> s.cell()))
                .process(new CoverageCheckFunction(gaps))
                .uid("coverage-check").name("coverage check");
        var sanctions = env
                .fromSource(KafkaIO.referenceSource(bootstrap, groupId + "-ref", Topics.REF_SANCTIONS, new SanctionsUpdateDeserializer()),
                        NoEventTime.<SanctionsUpdate>alwaysMax(), Topics.REF_SANCTIONS)
                .uid("sanctions-source")
                .broadcast(SanctionsFunction.SANCTIONS);
        SingleOutputStreamOperator<Event> sanctionEvents = enriched.keyBy(e -> e.position().mmsi())
                .connect(sanctions)
                .process(new SanctionsFunction(config.pipeline().sanctions().nameMatchMinScore(), config.pipeline().stateTtl().vessel()))
                .uid("sanctions-match").name("sanctions match");

        sanctionEvents.getSideOutput(SanctionsFunction.VESSELS)
                .sinkTo(KafkaIO.sink(bootstrap, new JsonRecordSerializer<VesselUpdate>(Topics.ONTOLOGY_VESSELS,
                        VesselUpdate::vesselId, VesselUpdate::timestampMs, VesselUpdate::vessel)))
                .uid("vessels-sink").name(Topics.ONTOLOGY_VESSELS);

        var ttl = config.pipeline().stateTtl().vessel();
        SingleOutputStreamOperator<Event> identityEvents = enriched.keyBy(e -> e.position().mmsi())
                .process(new IdentityFunction(ttl))
                .uid("identity").name("identity");
        identityEvents.getSideOutput(IdentityFunction.OBSERVATIONS)
                .sinkTo(KafkaIO.<IdentityObservation>jsonSink(bootstrap, Topics.ONTOLOGY_IDENTITY,
                        IdentityObservation::mmsi, IdentityObservation::lastSeenMs))
                .uid("identity-sink").name(Topics.ONTOLOGY_IDENTITY);
        DataStream<Event> imoEvents = identityEvents.getSideOutput(IdentityFunction.IMO_OBSERVATIONS)
                .keyBy(ImoObservation::imo)
                .process(new ImoIdentityFunction(Duration.ofDays(30)))
                .uid("imo-identity").name("imo identity");

        gapEvents.union(sanctionEvents, identityEvents, imoEvents).sinkTo(KafkaIO.<Event>jsonSink(bootstrap, Topics.EVENTS, Event::mmsi,
                        e -> e.endMs() == null ? e.startMs() : e.endMs()))
                .uid("events-sink").name(Topics.EVENTS);

        env.execute("vessel-job");
    }
}
