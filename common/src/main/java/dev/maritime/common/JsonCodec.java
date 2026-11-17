package dev.maritime.common;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.UncheckedIOException;

public final class JsonCodec {

    private final ObjectMapper mapper = new ObjectMapper();

    public String toJson(RawEnvelope envelope) {
        try {
            return mapper.writeValueAsString(envelope);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException("Cannot serialize envelope", e);
        }
    }

    public RawEnvelope fromJson(String json) {
        try {
            return mapper.readValue(json, RawEnvelope.class);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException("Cannot parse envelope", e);
        }
    }
}
