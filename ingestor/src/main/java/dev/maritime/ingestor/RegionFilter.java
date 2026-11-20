package dev.maritime.ingestor;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import dev.maritime.common.RawEnvelope;
import dev.maritime.common.RawEnvelope.Kind;
import dev.maritime.common.config.RegionConfig;

import java.io.IOException;

/** Drops location messages outside the region. */
final class RegionFilter {

    enum Verdict { KEEP, OUTSIDE_REGION, NO_POSITION }

    private static final JsonFactory JSON = new JsonFactory();

    private final RegionConfig region;

    RegionFilter(RegionConfig region) {
        this.region = region;
    }

    Verdict check(RawEnvelope envelope) {
        if (envelope.kind() != Kind.LOCATION) {
            return Verdict.KEEP;
        }
        double[] latLon = latLon(envelope.payload());
        if (latLon == null) {
            return Verdict.NO_POSITION;
        }
        return region.contains(latLon[0], latLon[1]) ? Verdict.KEEP : Verdict.OUTSIDE_REGION;
    }

    private static double[] latLon(String payload) {
        Double lat = null;
        Double lon = null;
        try (JsonParser p = JSON.createParser(payload)) {
            if (p.nextToken() != JsonToken.START_OBJECT) {
                return null;
            }
            while (p.nextToken() == JsonToken.FIELD_NAME) {
                String field = p.currentName();
                JsonToken value = p.nextToken();
                if (("lat".equals(field) || "lon".equals(field)) && value.isNumeric()) {
                    if ("lat".equals(field)) {
                        lat = p.getDoubleValue();
                    } else {
                        lon = p.getDoubleValue();
                    }
                    if (lat != null && lon != null) {
                        return new double[] {lat, lon};
                    }
                } else {
                    p.skipChildren();
                }
            }
        } catch (IOException e) {
            return null;
        }
        return null;
    }
}
