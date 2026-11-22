package dev.maritime.flink.clean;

import dev.maritime.common.ais.AisCleaner;
import dev.maritime.common.ais.Position;
import dev.maritime.common.ais.QuarantineReason;
import dev.maritime.common.ais.Quarantined;
import dev.maritime.common.ais.RawRef;
import dev.maritime.common.ais.StaticInfo;
import dev.maritime.flink.kafka.RawRecord;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.EnumMap;
import java.util.Map;
import java.util.stream.Collectors;

/** Cleans raw records: positions go to the main output, static info and quarantined records to side outputs. */
public final class CleanFunction extends ProcessFunction<RawRecord, Position> {

    public static final OutputTag<StaticInfo> STATIC_INFO = new OutputTag<>("static-info", TypeInformation.of(StaticInfo.class));
    public static final OutputTag<Quarantined> QUARANTINE = new OutputTag<>("quarantine", TypeInformation.of(Quarantined.class));

    private static final Logger log = LoggerFactory.getLogger(CleanFunction.class);
    private static final long LOG_EVERY_MS = 60_000;

    private transient AisCleaner cleaner;
    private transient Counter positions;
    private transient Counter staticInfos;
    private transient Map<QuarantineReason, Counter> quarantined;
    private transient long nextLogAtMs;

    @Override
    public void open(OpenContext openContext) {
        cleaner = new AisCleaner();
        var metrics = getRuntimeContext().getMetricGroup();
        positions = metrics.counter("positions");
        staticInfos = metrics.counter("staticInfos");
        quarantined = new EnumMap<>(QuarantineReason.class);
        for (QuarantineReason reason : QuarantineReason.values()) {
            quarantined.put(reason, metrics.addGroup("quarantine").counter(reason.name()));
        }
        nextLogAtMs = System.currentTimeMillis() + LOG_EVERY_MS;
    }

    @Override
    public void processElement(RawRecord in, Context ctx, Collector<Position> out) {
        var ref = new RawRef(in.topic(), in.partition(), in.offset());
        switch (cleaner.clean(in.value() == null ? "" : in.value(), ref, in.timestamp())) {
            case Position p -> {
                positions.inc();
                out.collect(p);
            }
            case StaticInfo s -> {
                staticInfos.inc();
                ctx.output(STATIC_INFO, s);
            }
            case Quarantined q -> {
                quarantined.get(q.reason()).inc();
                ctx.output(QUARANTINE, q);
            }
        }
        maybeLog();
    }

    private void maybeLog() {
        long now = System.currentTimeMillis();
        if (now < nextLogAtMs) {
            return;
        }
        nextLogAtMs = now + LOG_EVERY_MS;
        String reasons = quarantined.entrySet().stream()
                .filter(e -> e.getValue().getCount() > 0)
                .map(e -> e.getKey() + "=" + e.getValue().getCount())
                .collect(Collectors.joining(" "));
        log.info("subtask {}: positions={} staticInfos={} quarantined[{}]",
                getRuntimeContext().getTaskInfo().getIndexOfThisSubtask(),
                positions.getCount(), staticInfos.getCount(), reasons);
    }
}
