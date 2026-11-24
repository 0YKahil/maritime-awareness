package dev.maritime.flink.vessel;

import dev.maritime.common.Topics;
import dev.maritime.common.ais.EnrichedPosition;
import dev.maritime.common.ais.Position;
import dev.maritime.common.ais.Quarantined;
import dev.maritime.common.ais.StaticInfo;
import dev.maritime.common.config.ConfigLoader;
import dev.maritime.common.config.MaritimeConfig;
import dev.maritime.flink.JobArgs;
import dev.maritime.flink.kafka.EventTime;
import dev.maritime.flink.kafka.KafkaIO;
import dev.maritime.flink.kafka.ParseJson;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.nio.file.Path;

/** Per-vessel state: joins clean positions with static info and filters impossible positions. */
public final class VesselJob {

    public static void main(String[] argv) throws Exception {
        var args = JobArgs.parse(argv);
        String bootstrap = args.bootstrapServers();
        String groupId = args.get("group-id", "vessel-job");
        MaritimeConfig config = ConfigLoader.load(Path.of(args.get("config-dir", "config")), args.get("region", "gulf-of-finland"));
        var watermarks = EventTime.fromKafkaTimestamp(config.pipeline().watermark().maxOutOfOrderness(), config.pipeline().watermark().idleTimeout());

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
                .process(new VesselStateFunction(config.pipeline().vessel().maxImpliedSpeedKn(), config.pipeline().stateTtl().vessel()))
                .uid("vessel-state").name("vessel state");

        enriched.sinkTo(KafkaIO.<EnrichedPosition>jsonSink(bootstrap, Topics.POSITIONS_ENRICHED,
                        e -> e.position().mmsi(), e -> e.position().eventTimeMs()))
                .uid("enriched-sink").name(Topics.POSITIONS_ENRICHED);
        enriched.getSideOutput(VesselStateFunction.QUARANTINE)
                .sinkTo(KafkaIO.<Quarantined>jsonSink(bootstrap, Topics.QUARANTINE, Quarantined::mmsi, Quarantined::receivedAtMs))
                .uid("vessel-quarantine-sink").name(Topics.QUARANTINE);

        env.execute("vessel-job");
    }
}
