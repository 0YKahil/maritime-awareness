package dev.maritime.flink.sanctions;

import dev.maritime.common.JsonCodec;
import dev.maritime.common.ais.EnrichedPosition;
import dev.maritime.common.event.Event;
import dev.maritime.common.sanctions.SanctionsEntry;
import dev.maritime.common.sanctions.SanctionsMatch;
import dev.maritime.common.sanctions.SanctionsMatcher;
import dev.maritime.common.sanctions.VesselIdentity;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/** Matches each vessel against the broadcast sanctions list when its identity or the list changes, and alerts once per day. */
public class SanctionsFunction extends KeyedBroadcastProcessFunction<String, EnrichedPosition, SanctionsUpdate, Event> {

    public static final MapStateDescriptor<String, String> SANCTIONS =
            new MapStateDescriptor<>("sanctions", Types.STRING, Types.STRING);

    private static final long DAY_MS = Duration.ofDays(1).toMillis();

    private final double nameMinScore;
    private final Duration stateTtl;

    private transient ValueStateDescriptor<VesselSanctions> vesselDescriptor;
    private transient ValueState<VesselSanctions> vessel;
    private transient SanctionsMatcher matcher;
    private transient JsonCodec codec;

    private transient Counter alerts;
    private transient Counter rematched;

    public SanctionsFunction(double nameMinScore, Duration stateTtl) {
        this.nameMinScore = nameMinScore;
        this.stateTtl = stateTtl;
    }

    @Override
    public void open(OpenContext openContext) {
        vesselDescriptor = new ValueStateDescriptor<>("vesselSanctions", VesselSanctions.class);
        vesselDescriptor.enableTimeToLive(StateTtlConfig.newBuilder(stateTtl).build());
        vessel = getRuntimeContext().getState(vesselDescriptor);
        codec = new JsonCodec();
        alerts = getRuntimeContext().getMetricGroup().counter("sanctionsAlerts");
        rematched = getRuntimeContext().getMetricGroup().counter("sanctionsRematched");
        getRuntimeContext().getMetricGroup().gauge("sanctionsEntries", () -> matcher == null ? 0 : matcher.size());
    }

    @Override
    public void processElement(EnrichedPosition e, ReadOnlyContext ctx, Collector<Event> out) throws Exception {
        SanctionsMatcher m = matcher(ctx.getBroadcastState(SANCTIONS));
        VesselIdentity identity = new VesselIdentity(e.position().mmsi(), e.imo(), e.name());
        VesselSanctions current = vessel.value();
        if (current == null || !current.sameIdentity(identity)) {
            Long lastAlertDay = current == null ? null : current.lastAlertDay();
            current = new VesselSanctions(identity.mmsi(), identity.imo(), identity.name(), m.match(identity), lastAlertDay);
        }

        List<SanctionsMatch> strong = current.matches().stream().filter(x -> x.method().strong()).toList();
        long day = Math.floorDiv(e.position().eventTimeMs(), DAY_MS);
        if (!strong.isEmpty() && (current.lastAlertDay() == null || current.lastAlertDay() != day)) {
            out.collect(SanctionsEvents.seen(e, strong));
            alerts.inc();
            current = current.withLastAlertDay(day);
        }
        vessel.update(current);
    }

    @Override
    public void processBroadcastElement(SanctionsUpdate update, Context ctx, Collector<Event> out) throws Exception {
        BroadcastState<String, String> state = ctx.getBroadcastState(SANCTIONS);
        SanctionsMatcher m = matcher(state);
        SanctionsEntry entry = update.json() == null ? null : codec.fromJson(update.json(), SanctionsEntry.class);
        if (entry == null) {
            state.remove(update.entityId());
            m.remove(update.entityId());
        } else {
            state.put(update.entityId(), update.json());
            m.put(entry);
        }

        ctx.applyToKeyedState(vesselDescriptor, (key, s) -> {
            VesselSanctions v = s.value();
            if (v == null) {
                return;
            }
            boolean hadMatch = v.matches().stream().anyMatch(x -> x.entityId().equals(update.entityId()));
            if (hadMatch || (entry != null && m.matches(v.identity(), entry))) {
                s.update(v.withMatches(m.match(v.identity())));
                rematched.inc();
            }
        });
    }

    private SanctionsMatcher matcher(ReadOnlyBroadcastState<String, String> state) throws Exception {
        if (matcher == null) {
            matcher = new SanctionsMatcher(nameMinScore);
            for (Map.Entry<String, String> e : state.immutableEntries()) {
                matcher.put(codec.fromJson(e.getValue(), SanctionsEntry.class));
            }
        }
        return matcher;
    }
}
