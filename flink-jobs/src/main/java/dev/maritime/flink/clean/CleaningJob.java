package dev.maritime.flink.clean;

import dev.maritime.common.Topics;
import dev.maritime.common.ais.Position;
import dev.maritime.common.ais.Quarantined;
import dev.maritime.common.ais.StaticInfo;
import dev.maritime.flink.JobArgs;
import dev.maritime.flink.kafka.KafkaIO;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/** Reads ais.raw and writes clean positions, clean static info and quarantined records. */
public final class CleaningJob {

    public static void main(String[] argv) throws Exception {
        var args = JobArgs.parse(argv);
        String bootstrap = args.bootstrapServers();

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(30_000);

        SingleOutputStreamOperator<Position> positions = env
                .fromSource(KafkaIO.source(bootstrap, args.get("group-id", "cleaning-job"), Topics.RAW),
                        WatermarkStrategy.noWatermarks(), "ais.raw")
                .uid("raw-source")
                .process(new CleanFunction())
                .uid("clean")
                .name("clean");

        positions.sinkTo(KafkaIO.<Position>jsonSink(bootstrap, Topics.POSITIONS_CLEAN, Position::mmsi, Position::eventTimeMs))
                .uid("positions-sink").name(Topics.POSITIONS_CLEAN);
        positions.getSideOutput(CleanFunction.STATIC_INFO)
                .sinkTo(KafkaIO.<StaticInfo>jsonSink(bootstrap, Topics.STATIC_CLEAN, StaticInfo::mmsi, StaticInfo::eventTimeMs))
                .uid("static-sink").name(Topics.STATIC_CLEAN);
        positions.getSideOutput(CleanFunction.QUARANTINE)
                .sinkTo(KafkaIO.<Quarantined>jsonSink(bootstrap, Topics.QUARANTINE, Quarantined::mmsi, Quarantined::receivedAtMs))
                .uid("quarantine-sink").name(Topics.QUARANTINE);

        env.execute("cleaning-job");
    }
}
