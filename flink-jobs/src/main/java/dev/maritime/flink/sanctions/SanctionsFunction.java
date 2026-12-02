package dev.maritime.flink.sanctions;

import dev.maritime.common.JsonCodec;
import dev.maritime.common.ais.EnrichedPosition;
import dev.maritime.common.ais.Flags;
import dev.maritime.common.ontology.Vessel;
import dev.maritime.flink.identity.VesselUpdate;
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
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** Matches each vessel against the broadcast sanctions list when its identity or the list changes, alerts once per day, and publishes Vessel objects. */
public class SanctionsFunction extends KeyedBroadcastProcessFunction<String, EnrichedPosition, SanctionsUpdate, Event> {

    public static final MapStateDescriptor<String, String> SANCTIONS =
            new MapStateDescriptor<>("sanctions", Types.STRING, Types.STRING);
    public static final OutputTag<VesselUpdate> VESSELS = new OutputTag<>("vessels", TypeInformation.of(VesselUpdate.class));

    private final double nameMinScore;
    private final Duration stateTtl;

    private transient ValueStateDescriptor<VesselSanctions> vesselDescriptor;
    private transient ValueState<VesselSanctions> vessel;
    private transient ValueState<Vessel> published;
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
        var publishedDescriptor = new ValueStateDescriptor<>("publishedVessel", Vessel.class);
        publishedDescriptor.enableTimeToLive(StateTtlConfig.newBuilder(stateTtl).build());
        published = getRuntimeContext().getState(publishedDescriptor);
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
            String lastAlertId = current == null ? null : current.lastAlertId();
            current = new VesselSanctions(identity.mmsi(), identity.imo(), identity.name(), m.match(identity), lastAlertId);
        }

        List<SanctionsMatch> strong = current.matches().stream().filter(x -> x.method().strong()).toList();
        if (!strong.isEmpty()) {
            Event alert = SanctionsEvents.seen(e, strong);
            if (!alert.eventId().equals(current.lastAlertId())) {
                out.collect(alert);
                alerts.inc();
                current = current.withLastAlertId(alert.eventId());
            }
        }
        vessel.update(current);
        publish(e, current, ctx);
    }

    private void publish(EnrichedPosition e, VesselSanctions s, ReadOnlyContext ctx) throws Exception {
        long t = e.position().eventTimeMs();
        List<SanctionsMatch> strong = s.matches().stream().filter(x -> x.method().strong()).toList();
        Vessel last = published.value();
        String vesselId = SanctionsEvents.vesselId(e.position().mmsi(), e.imo());
        List<String> mergedFrom = last == null ? new ArrayList<>() : new ArrayList<>(last.mergedFrom());
        Vessel v = new Vessel(vesselId, mergedFrom, e.imo(), e.position().mmsi(), e.name(), e.callSign(), e.shipType(),
                Flags.fromMmsi(e.position().mmsi()), e.lengthM(),
                strong.stream().anyMatch(SanctionsMatch::sanctioned), strong.stream().anyMatch(SanctionsMatch::shadowFleet),
                s.matches().isEmpty() ? null : s.matches().getFirst().confidence(),
                s.matches().stream().map(SanctionsMatch::entityId).collect(Collectors.toCollection(ArrayList::new)), t);
        if (v.sameAs(last)) {
            return;
        }
        if (last != null && !last.vesselId().equals(vesselId)) {
            List<String> merged = new ArrayList<>(mergedFrom);
            if (last.vesselId().startsWith("MMSI:")) {
                merged.add(last.vesselId());
                ctx.output(VESSELS, new VesselUpdate(last.vesselId(), null, t));
            }
            v = new Vessel(v.vesselId(), merged, v.imo(), v.mmsi(), v.name(), v.callSign(), v.shipType(), v.flag(),
                    v.lengthM(), v.sanctioned(), v.shadowFleet(), v.bestMatchConfidence(), v.matchedEntityIds(), t);
        }
        ctx.output(VESSELS, new VesselUpdate(vesselId, v, t));
        published.update(v);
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
