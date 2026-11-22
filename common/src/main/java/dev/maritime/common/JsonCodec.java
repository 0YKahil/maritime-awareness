package dev.maritime.common;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.UncheckedIOException;

/** Converts project records to and from JSON. Thread-safe. */
public final class JsonCodec {

    private final ObjectMapper mapper = new ObjectMapper();

    public String toJson(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException("Cannot serialize " + value.getClass().getSimpleName(), e);
        }
    }

    public <T> T fromJson(String json, Class<T> type) {
        try {
            return mapper.readValue(json, type);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException("Cannot parse " + type.getSimpleName(), e);
        }
    }

    public RawEnvelope fromJson(String json) {
        return fromJson(json, RawEnvelope.class);
    }

    public Heartbeat heartbeatFromJson(String json) {
        return fromJson(json, Heartbeat.class);
    }
}
