package dev.maritime.flink.identity;

import dev.maritime.common.ais.EnrichedPosition;
import dev.maritime.common.ais.Imo;
import dev.maritime.common.event.Event;
import dev.maritime.common.ontology.IdentityObservation;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Duration;

/** Per MMSI: records each distinct name, call sign and IMO, and emits IDENTITY_CHANGE once a new value has held for an hour. */
public class IdentityFunction extends KeyedProcessFunction<String, EnrichedPosition, Event> {

    public static final OutputTag<IdentityObservation> OBSERVATIONS =
            new OutputTag<>("identity-observations", TypeInformation.of(IdentityObservation.class));
    public static final OutputTag<ImoObservation> IMO_OBSERVATIONS =
            new OutputTag<>("imo-observations", TypeInformation.of(ImoObservation.class));

    static final String NAME = "NAME";
    static final String CALL_SIGN = "CALL_SIGN";
    static final String IMO = "IMO";
    static final long CONFIRM_AFTER_MS = Duration.ofHours(1).toMillis();

    private final Duration stateTtl;

    private transient ValueState<CurrentIdentity> current;
    private transient ValueState<PendingIdentity> pending;
    private transient MapState<String, IdentityObservation> observations;
    private transient Counter changes;

    public IdentityFunction(Duration stateTtl) {
        this.stateTtl = stateTtl;
    }

    @Override
    public void open(OpenContext openContext) {
        var ttl = StateTtlConfig.newBuilder(stateTtl).build();
        var currentDescriptor = new ValueStateDescriptor<>("currentIdentity", CurrentIdentity.class);
        currentDescriptor.enableTimeToLive(ttl);
        current = getRuntimeContext().getState(currentDescriptor);
        var pendingDescriptor = new ValueStateDescriptor<>("pendingIdentity", PendingIdentity.class);
        pendingDescriptor.enableTimeToLive(ttl);
        pending = getRuntimeContext().getState(pendingDescriptor);
        var observationsDescriptor = new MapStateDescriptor<>("identityObservations", Types.STRING, TypeInformation.of(IdentityObservation.class));
        observationsDescriptor.enableTimeToLive(ttl);
        observations = getRuntimeContext().getMapState(observationsDescriptor);
        changes = getRuntimeContext().getMetricGroup().counter("identityChanges");
    }

    @Override
    public void processElement(EnrichedPosition e, Context ctx, Collector<Event> out) throws Exception {
        if (e.staticEventTimeMs() == null) {
            return;
        }
        CurrentIdentity before = current.value();
        CurrentIdentity now = new CurrentIdentity(e.name(), e.callSign(), e.imo());
        long t = e.position().eventTimeMs();
        if (now.equals(before)) {
            pending.clear();
            return;
        }
        if (before != null) {
            PendingIdentity waiting = pending.value();
            if (waiting == null || !waiting.identity().equals(now)) {
                pending.update(new PendingIdentity(now, t));
                return;
            }
            if (t - waiting.firstSeenMs() < CONFIRM_AFTER_MS) {
                return;
            }
            t = waiting.firstSeenMs();
            pending.clear();
        }
        String vesselId = Imo.isValid(e.imo()) ? "IMO:" + e.imo() : "MMSI:" + e.position().mmsi();
        track(NAME, before == null ? null : before.name(), now.name(), vesselId, t, e, ctx, out);
        track(CALL_SIGN, before == null ? null : before.callSign(), now.callSign(), vesselId, t, e, ctx, out);
        track(IMO, before == null ? null : before.imo(), now.imo(), vesselId, t, e, ctx, out);
        if (Imo.isValid(now.imo()) && (before == null || !now.imo().equals(before.imo()))) {
            ctx.output(IMO_OBSERVATIONS, new ImoObservation(now.imo(), e.position().mmsi(), t));
        }
        current.update(now);
    }

    private void track(String field, String oldValue, String newValue, String vesselId, long t, EnrichedPosition e,
                       Context ctx, Collector<Event> out) throws Exception {
        if (newValue == null || newValue.equals(oldValue)) {
            return;
        }
        String mmsi = e.position().mmsi();
        IdentityObservation seen = observations.get(field + ":" + newValue);
        IdentityObservation updated = seen == null
                ? new IdentityObservation(mmsi, field, newValue, t, t)
                : new IdentityObservation(mmsi, field, newValue, seen.firstSeenMs(), t);
        observations.put(field + ":" + newValue, updated);
        ctx.output(OBSERVATIONS, updated);

        if (oldValue != null) {
            IdentityObservation previous = observations.get(field + ":" + oldValue);
            IdentityObservation closed = previous == null
                    ? new IdentityObservation(mmsi, field, oldValue, t, t)
                    : new IdentityObservation(mmsi, field, oldValue, previous.firstSeenMs(), t);
            observations.put(field + ":" + oldValue, closed);
            ctx.output(OBSERVATIONS, closed);
            out.collect(IdentityEvents.fieldChanged(vesselId, e.position(), t, closed, newValue));
            changes.inc();
        }
    }
}
