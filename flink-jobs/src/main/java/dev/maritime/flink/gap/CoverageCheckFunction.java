package dev.maritime.flink.gap;

import dev.maritime.common.event.Event;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Per grid cell: confirms gap candidates only if other vessels kept being received in the cell during the gap. */
public class CoverageCheckFunction extends KeyedCoProcessFunction<String, CellPing, GapSignal, Event> {

    private final GapSettings settings;

    private transient MapState<Long, List<String>> vesselsByWindow;
    private transient MapState<String, GapSignal> pending;
    private transient MapState<String, GapSignal> closedBeforeDecision;
    private transient MapState<String, ConfirmedGap> confirmed;

    private transient Counter confirmedCount;
    private transient Counter noCoverageCount;
    private transient Counter closedCount;

    public CoverageCheckFunction(GapSettings settings) {
        this.settings = settings;
    }

    @Override
    public void open(OpenContext openContext) {
        var ctx = getRuntimeContext();
        vesselsByWindow = ctx.getMapState(new MapStateDescriptor<>("vesselsByWindow", Types.LONG, Types.LIST(Types.STRING)));
        pending = ctx.getMapState(new MapStateDescriptor<>("pending", Types.STRING, TypeInformation.of(GapSignal.class)));
        closedBeforeDecision = ctx.getMapState(new MapStateDescriptor<>("closedBeforeDecision", Types.STRING, TypeInformation.of(GapSignal.class)));
        var confirmedDescriptor = new MapStateDescriptor<>("confirmed", Types.STRING, TypeInformation.of(ConfirmedGap.class));
        confirmedDescriptor.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofMillis(settings.stateTtlMs())).build());
        confirmed = ctx.getMapState(confirmedDescriptor);

        var metrics = ctx.getMetricGroup();
        confirmedCount = metrics.counter("gapsConfirmed");
        noCoverageCount = metrics.counter("gapsNoCoverage");
        closedCount = metrics.counter("gapsClosed");
    }

    @Override
    public void processElement1(CellPing ping, Context ctx, Collector<Event> out) throws Exception {
        long window = windowStart(ping.eventTimeMs());
        List<String> vessels = vesselsByWindow.get(window);
        if (vessels == null) {
            vessels = new ArrayList<>();
            ctx.timerService().registerEventTimeTimer(window + retentionMs());
        }
        if (!vessels.contains(ping.mmsi())) {
            vessels.add(ping.mmsi());
            vesselsByWindow.put(window, vessels);
        }
    }

    @Override
    public void processElement2(GapSignal signal, Context ctx, Collector<Event> out) throws Exception {
        switch (signal.kind()) {
            case OPEN -> {
                pending.put(signal.gapId(), signal);
                ctx.timerService().registerEventTimeTimer(signal.decideAtMs(settings));
            }
            case CLOSED -> {
                if (pending.contains(signal.gapId())) {
                    closedBeforeDecision.put(signal.gapId(), signal);
                    return;
                }
                ConfirmedGap gap = confirmed.get(signal.gapId());
                if (gap != null) {
                    out.collect(GapEvents.closed(gap, signal));
                    confirmed.remove(signal.gapId());
                    closedCount.inc();
                }
            }
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Event> out) throws Exception {
        List<GapSignal> due = new ArrayList<>();
        for (GapSignal s : pending.values()) {
            if (s.decideAtMs(settings) <= timestamp) {
                due.add(s);
            }
        }
        for (GapSignal s : due) {
            pending.remove(s.gapId());
            decide(s, out);
        }

        List<Long> expired = new ArrayList<>();
        for (Map.Entry<Long, List<String>> e : vesselsByWindow.entries()) {
            if (e.getKey() + retentionMs() <= timestamp) {
                expired.add(e.getKey());
            }
        }
        for (Long window : expired) {
            vesselsByWindow.remove(window);
        }
    }

    private void decide(GapSignal open, Collector<Event> out) throws Exception {
        long gapEnd = open.lastSeenMs() + settings.minGapMs();
        int total = 0;
        int covered = 0;
        for (long w = windowStart(open.lastSeenMs()) + settings.windowMs(); w + settings.windowMs() <= gapEnd; w += settings.windowMs()) {
            total++;
            List<String> vessels = vesselsByWindow.get(w);
            long others = vessels == null ? 0 : vessels.stream().filter(m -> !m.equals(open.mmsi())).count();
            if (others >= settings.minVessels()) {
                covered++;
            }
        }
        ConfirmedGap gap = new ConfirmedGap(open, covered, total);
        if (settings.requireCoverage() && gap.coverage() < settings.minFraction()) {
            noCoverageCount.inc();
            closedBeforeDecision.remove(open.gapId());
            return;
        }
        confirmedCount.inc();
        out.collect(GapEvents.open(gap));

        GapSignal closed = closedBeforeDecision.get(open.gapId());
        if (closed != null) {
            closedBeforeDecision.remove(open.gapId());
            out.collect(GapEvents.closed(gap, closed));
            closedCount.inc();
        } else {
            confirmed.put(open.gapId(), gap);
        }
    }

    private long windowStart(long timeMs) {
        return Math.floorDiv(timeMs, settings.windowMs()) * settings.windowMs();
    }

    private long retentionMs() {
        return settings.minGapMs() + settings.slackMs() + 2 * settings.windowMs();
    }
}
