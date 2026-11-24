package dev.maritime.flink.kafka;

import dev.maritime.common.JsonCodec;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Parses JSON Kafka values into records, skipping values that don't parse. */
public final class ParseJson<T> extends RichFlatMapFunction<RawRecord, T> {

    private static final Logger log = LoggerFactory.getLogger(ParseJson.class);

    private final Class<T> type;
    private transient JsonCodec codec;

    public ParseJson(Class<T> type) {
        this.type = type;
    }

    @Override
    public void open(OpenContext openContext) {
        codec = new JsonCodec();
    }

    @Override
    public void flatMap(RawRecord in, Collector<T> out) {
        try {
            out.collect(codec.fromJson(in.value(), type));
        } catch (RuntimeException e) {
            log.warn("Skipping unparseable {} at {}-{}@{}: {}", type.getSimpleName(), in.topic(), in.partition(), in.offset(), e.getMessage());
        }
    }
}
