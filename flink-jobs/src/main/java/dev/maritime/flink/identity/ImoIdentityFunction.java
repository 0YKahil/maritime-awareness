package dev.maritime.flink.identity;

import dev.maritime.common.event.Event;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** Per IMO: flags an IMO reported by more than one MMSI. */
public class ImoIdentityFunction extends KeyedProcessFunction<String, ImoObservation, Event> {

    private final Duration stateTtl;

    private transient MapState<String, Long> lastSeenByMmsi;
    private transient Counter shared;

    public ImoIdentityFunction(Duration stateTtl) {
        this.stateTtl = stateTtl;
    }

    @Override
    public void open(OpenContext openContext) {
        var descriptor = new MapStateDescriptor<>("lastSeenByMmsi", Types.STRING, Types.LONG);
        descriptor.enableTimeToLive(StateTtlConfig.newBuilder(stateTtl).build());
        lastSeenByMmsi = getRuntimeContext().getMapState(descriptor);
        shared = getRuntimeContext().getMetricGroup().counter("imoSharedByMmsis");
    }

    @Override
    public void processElement(ImoObservation obs, Context ctx, Collector<Event> out) throws Exception {
        boolean isNew = !lastSeenByMmsi.contains(obs.mmsi());
        lastSeenByMmsi.put(obs.mmsi(), obs.eventTimeMs());
        if (!isNew) {
            return;
        }
        List<String> mmsis = new ArrayList<>();
        lastSeenByMmsi.keys().forEach(mmsis::add);
        if (mmsis.size() > 1) {
            mmsis.sort(String::compareTo);
            out.collect(IdentityEvents.imoSharedByMmsis(obs, mmsis));
            shared.inc();
        }
    }
}
