package dev.maritime.flink.vessel;

import dev.maritime.common.Geo;
import dev.maritime.common.ais.EnrichedPosition;
import dev.maritime.common.ais.Position;
import dev.maritime.common.ais.QuarantineReason;
import dev.maritime.common.ais.Quarantined;
import dev.maritime.common.ais.StaticInfo;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Duration;

/** Keeps each vessel's last good position and latest static info, rejecting out-of-order and impossible positions. */
public class VesselStateFunction extends KeyedCoProcessFunction<String, Position, StaticInfo, EnrichedPosition> {

    public static final OutputTag<Quarantined> QUARANTINE = new OutputTag<>("vessel-quarantine", TypeInformation.of(Quarantined.class));

    static final double MIN_JUMP_NM = 0.1;

    private final double maxImpliedSpeedKn;
    private final Duration stateTtl;

    private transient ValueState<Position> lastGood;
    private transient ValueState<Position> lastRejected;
    private transient ValueState<StaticInfo> lastStatic;
    private transient ValueState<Long> cleanupTimer;

    public VesselStateFunction(double maxImpliedSpeedKn, Duration stateTtl) {
        this.maxImpliedSpeedKn = maxImpliedSpeedKn;
        this.stateTtl = stateTtl;
    }

    @Override
    public void open(OpenContext openContext) {
        var ttl = StateTtlConfig.newBuilder(stateTtl).build();
        lastGood = getRuntimeContext().getState(withTtl(new ValueStateDescriptor<>("lastGood", Position.class), ttl));
        lastRejected = getRuntimeContext().getState(withTtl(new ValueStateDescriptor<>("lastRejected", Position.class), ttl));
        lastStatic = getRuntimeContext().getState(withTtl(new ValueStateDescriptor<>("lastStatic", StaticInfo.class), ttl));
        cleanupTimer = getRuntimeContext().getState(new ValueStateDescriptor<>("cleanupTimer", Long.class));
    }

    @Override
    public void processElement1(Position p, Context ctx, Collector<EnrichedPosition> out) throws Exception {
        Position prev = lastGood.value();
        if (prev != null) {
            if (p.eventTimeMs() < prev.eventTimeMs()) {
                ctx.output(QUARANTINE, quarantine(QuarantineReason.OUT_OF_ORDER, p, "older than last good position at " + prev.eventTimeMs()));
                return;
            }
            if (p.eventTimeMs() == prev.eventTimeMs() && p.lat() == prev.lat() && p.lon() == prev.lon()) {
                ctx.output(QUARANTINE, quarantine(QuarantineReason.DUPLICATE, p, "same time and position as last good"));
                return;
            }
            if (isJump(prev, p) && !confirmsLastRejected(p)) {
                lastRejected.update(p);
                double speed = speedKn(prev, p);
                ctx.output(QUARANTINE, quarantine(QuarantineReason.IMPOSSIBLE_JUMP, p, String.format(
                        "implied %.0f kn from %.5f,%.5f", speed, prev.lat(), prev.lon())));
                return;
            }
        }
        lastGood.update(p);
        lastRejected.clear();
        out.collect(EnrichedPosition.of(p, lastStatic.value()));
        resetCleanupTimer(ctx, p.eventTimeMs());
    }

    @Override
    public void processElement2(StaticInfo s, Context ctx, Collector<EnrichedPosition> out) throws Exception {
        StaticInfo current = lastStatic.value();
        if (current == null || s.eventTimeMs() >= current.eventTimeMs()) {
            lastStatic.update(s);
        }
        resetCleanupTimer(ctx, s.eventTimeMs());
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<EnrichedPosition> out) throws Exception {
        Long scheduled = cleanupTimer.value();
        if (scheduled != null && scheduled == timestamp) {
            lastGood.clear();
            lastRejected.clear();
            lastStatic.clear();
            cleanupTimer.clear();
        }
    }

    /** A position that fails the speed check against the last good one, but agrees with the previous rejected one, means the last good one was the glitch. */
    private boolean confirmsLastRejected(Position p) throws Exception {
        Position rejected = lastRejected.value();
        return rejected != null && rejected.eventTimeMs() < p.eventTimeMs() && !isJump(rejected, p);
    }

    private boolean isJump(Position from, Position to) {
        double nm = Geo.distanceNm(from.lat(), from.lon(), to.lat(), to.lon());
        return nm > MIN_JUMP_NM && speedKn(from, to) > maxImpliedSpeedKn;
    }

    private static double speedKn(Position from, Position to) {
        return Geo.impliedSpeedKn(from.lat(), from.lon(), from.eventTimeMs(), to.lat(), to.lon(), to.eventTimeMs());
    }

    private void resetCleanupTimer(Context ctx, long eventTimeMs) throws Exception {
        Long previous = cleanupTimer.value();
        long next = eventTimeMs + stateTtl.toMillis();
        if (previous != null && previous >= next) {
            return;
        }
        if (previous != null) {
            ctx.timerService().deleteEventTimeTimer(previous);
        }
        ctx.timerService().registerEventTimeTimer(next);
        cleanupTimer.update(next);
    }

    private static Quarantined quarantine(QuarantineReason reason, Position p, String detail) {
        return new Quarantined(reason, detail, p.mmsi(), p.receivedAtMs(), p.rawRef(), null);
    }

    private static <T> ValueStateDescriptor<T> withTtl(ValueStateDescriptor<T> descriptor, StateTtlConfig ttl) {
        descriptor.enableTimeToLive(ttl);
        return descriptor;
    }
}
