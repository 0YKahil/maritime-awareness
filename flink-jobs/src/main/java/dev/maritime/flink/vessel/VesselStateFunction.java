package dev.maritime.flink.vessel;

import dev.maritime.common.Geo;
import dev.maritime.common.Grid;
import dev.maritime.common.ais.EnrichedPosition;
import dev.maritime.common.ais.Position;
import dev.maritime.common.ais.QuarantineReason;
import dev.maritime.common.ais.Quarantined;
import dev.maritime.common.ais.StaticInfo;
import dev.maritime.flink.gap.GapSettings;
import dev.maritime.flink.gap.GapSignal;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** Keeps each vessel's last good position and latest static info in event-time order, rejects impossible positions and signals AIS gaps. */
public class VesselStateFunction extends KeyedCoProcessFunction<String, Position, StaticInfo, EnrichedPosition> {

    public static final OutputTag<Quarantined> QUARANTINE = new OutputTag<>("vessel-quarantine", TypeInformation.of(Quarantined.class));
    public static final OutputTag<GapSignal> GAPS = new OutputTag<>("gap-signals", TypeInformation.of(GapSignal.class));

    static final double MIN_JUMP_NM = 0.1;

    private final double maxImpliedSpeedKn;
    private final Duration stateTtl;
    private final GapSettings gaps;

    private transient ValueState<Position> lastGood;
    private transient ValueState<Position> lastRejected;
    private transient ValueState<StaticInfo> lastStatic;
    private transient ValueState<Long> cleanupTimer;
    private transient ValueState<Long> gapTimer;
    private transient ValueState<GapSignal> openGap;
    private transient MapState<Long, List<Position>> bufferedPositions;
    private transient MapState<Long, List<StaticInfo>> bufferedStatics;

    private transient Counter gapCandidates;
    private transient Counter leftRegion;

    public VesselStateFunction(double maxImpliedSpeedKn, Duration stateTtl, GapSettings gaps) {
        this.maxImpliedSpeedKn = maxImpliedSpeedKn;
        this.stateTtl = stateTtl;
        this.gaps = gaps;
    }

    @Override
    public void open(OpenContext openContext) {
        var ttl = StateTtlConfig.newBuilder(stateTtl).build();
        lastGood = getRuntimeContext().getState(withTtl(new ValueStateDescriptor<>("lastGood", Position.class), ttl));
        lastRejected = getRuntimeContext().getState(withTtl(new ValueStateDescriptor<>("lastRejected", Position.class), ttl));
        lastStatic = getRuntimeContext().getState(withTtl(new ValueStateDescriptor<>("lastStatic", StaticInfo.class), ttl));
        cleanupTimer = getRuntimeContext().getState(new ValueStateDescriptor<>("cleanupTimer", Long.class));
        gapTimer = getRuntimeContext().getState(new ValueStateDescriptor<>("gapTimer", Long.class));
        openGap = getRuntimeContext().getState(new ValueStateDescriptor<>("openGap", GapSignal.class));
        bufferedPositions = getRuntimeContext().getMapState(new MapStateDescriptor<>("bufferedPositions",
                Types.LONG, Types.LIST(TypeInformation.of(Position.class))));
        bufferedStatics = getRuntimeContext().getMapState(new MapStateDescriptor<>("bufferedStatics",
                Types.LONG, Types.LIST(TypeInformation.of(StaticInfo.class))));
        gapCandidates = getRuntimeContext().getMetricGroup().counter("gapCandidates");
        leftRegion = getRuntimeContext().getMetricGroup().counter("gapsLeftRegion");
    }

    @Override
    public void processElement1(Position p, Context ctx, Collector<EnrichedPosition> out) throws Exception {
        if (p.eventTimeMs() <= ctx.timerService().currentWatermark()) {
            handlePosition(p, ctx, out);
            return;
        }
        buffer(bufferedPositions, p.eventTimeMs(), p);
        ctx.timerService().registerEventTimeTimer(p.eventTimeMs());
    }

    @Override
    public void processElement2(StaticInfo s, Context ctx, Collector<EnrichedPosition> out) throws Exception {
        if (s.eventTimeMs() <= ctx.timerService().currentWatermark()) {
            handleStatic(s, ctx);
            return;
        }
        buffer(bufferedStatics, s.eventTimeMs(), s);
        ctx.timerService().registerEventTimeTimer(s.eventTimeMs());
    }

    private void handlePosition(Position p, Context ctx, Collector<EnrichedPosition> out) throws Exception {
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
        closeOpenGap(ctx, p);
        resetGapTimer(ctx, p);
        resetCleanupTimer(ctx, p.eventTimeMs());
    }

    private void handleStatic(StaticInfo s, Context ctx) throws Exception {
        StaticInfo current = lastStatic.value();
        if (current == null || s.eventTimeMs() >= current.eventTimeMs()) {
            lastStatic.update(s);
        }
        resetCleanupTimer(ctx, s.eventTimeMs());
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<EnrichedPosition> out) throws Exception {
        for (StaticInfo s : takeDue(bufferedStatics, timestamp)) {
            handleStatic(s, ctx);
        }
        for (Position p : takeDue(bufferedPositions, timestamp)) {
            handlePosition(p, ctx, out);
        }
        Long gapAt = gapTimer.value();
        if (gapAt != null && gapAt == timestamp) {
            gapTimer.clear();
            openGap(ctx);
        }
        Long cleanupAt = cleanupTimer.value();
        if (cleanupAt != null && cleanupAt == timestamp) {
            lastGood.clear();
            lastRejected.clear();
            lastStatic.clear();
            cleanupTimer.clear();
            openGap.clear();
            Long gapAtCleanup = gapTimer.value();
            gapTimer.clear();
            if (gapAtCleanup != null) {
                deleteTimerIfUnused(ctx, gapAtCleanup);
            }
        }
    }

    /** Timers are shared by time, so one is only deleted when no gap, cleanup or buffered input still needs it. */
    private void deleteTimerIfUnused(Context ctx, long t) throws Exception {
        boolean needed = Long.valueOf(t).equals(gapTimer.value()) || Long.valueOf(t).equals(cleanupTimer.value())
                || bufferedPositions.contains(t) || bufferedStatics.contains(t);
        if (!needed) {
            ctx.timerService().deleteEventTimeTimer(t);
        }
    }

    private static <T> void buffer(MapState<Long, List<T>> buffer, long t, T value) throws Exception {
        List<T> at = buffer.get(t);
        if (at == null) {
            at = new ArrayList<>();
        }
        at.add(value);
        buffer.put(t, at);
    }

    /** Every buffered time has its own timer and timers fire in order, so only the timer's own time is due. */
    private static <T> List<T> takeDue(MapState<Long, List<T>> buffer, long t) throws Exception {
        List<T> due = buffer.get(t);
        if (due == null) {
            return List.of();
        }
        buffer.remove(t);
        return due;
    }

    private void openGap(OnTimerContext ctx) throws Exception {
        Position last = lastGood.value();
        if (last == null) {
            return;
        }
        if (gaps.distanceToRegionEdgeKm(last.lat(), last.lon()) < gaps.edgeMarginKm()) {
            leftRegion.inc();
            return;
        }
        StaticInfo info = lastStatic.value();
        GapSignal signal = new GapSignal(GapSignal.Kind.OPEN, last.mmsi() + "-" + last.eventTimeMs(), last.mmsi(),
                info == null ? null : info.name(), Grid.cell(last.lat(), last.lon()), last.eventTimeMs(),
                last.lat(), last.lon(), last.sogKn(), last.rawRef(), null, null, null, null);
        openGap.update(signal);
        gapCandidates.inc();
        ctx.output(GAPS, signal);
    }

    private void closeOpenGap(Context ctx, Position p) throws Exception {
        GapSignal open = openGap.value();
        if (open != null) {
            ctx.output(GAPS, open.closedAt(p.eventTimeMs(), p.lat(), p.lon(), p.rawRef()));
            openGap.clear();
        }
    }

    private void resetGapTimer(Context ctx, Position p) throws Exception {
        Long previous = gapTimer.value();
        if (previous != null) {
            gapTimer.clear();
            deleteTimerIfUnused(ctx, previous);
        }
        if (p.sogKn() != null && p.sogKn() > gaps.minPriorSpeedKn()) {
            long at = p.eventTimeMs() + gaps.minGapMs();
            ctx.timerService().registerEventTimeTimer(at);
            gapTimer.update(at);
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
        cleanupTimer.update(next);
        if (previous != null) {
            deleteTimerIfUnused(ctx, previous);
        }
        ctx.timerService().registerEventTimeTimer(next);
    }

    private static Quarantined quarantine(QuarantineReason reason, Position p, String detail) {
        return new Quarantined(reason, detail, p.mmsi(), p.receivedAtMs(), p.rawRef(), null);
    }

    private static <T> ValueStateDescriptor<T> withTtl(ValueStateDescriptor<T> descriptor, StateTtlConfig ttl) {
        descriptor.enableTimeToLive(ttl);
        return descriptor;
    }
}
