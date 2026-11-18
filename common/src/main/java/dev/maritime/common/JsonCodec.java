package dev.maritime.common;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.UncheckedIOException;

public final class JsonCodec {

    private final ObjectMapper mapper = new ObjectMapper();

    public String toJson(RawEnvelope envelope) {
        return write(envelope);
    }

    public String toJson(Heartbeat heartbeat) {
        return write(heartbeat);
    }

    public RawEnvelope fromJson(String json) {
        return read(json, RawEnvelope.class);
    }

    public Heartbeat heartbeatFromJson(String json) {
        return read(json, Heartbeat.class);
    }

    private String write(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException("Cannot serialize " + value.getClass().getSimpleName(), e);
        }
    }

    private <T> T read(String json, Class<T> type) {
        try {
            return mapper.readValue(json, type);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException("Cannot parse " + type.getSimpleName(), e);
        }
    }
}
