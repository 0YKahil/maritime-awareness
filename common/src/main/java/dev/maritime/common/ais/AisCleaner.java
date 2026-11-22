package dev.maritime.common.ais;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.maritime.common.JsonCodec;
import dev.maritime.common.RawEnvelope;

import java.time.Duration;
import java.util.regex.Pattern;

/** Parses, normalizes and validates raw AIS envelopes into clean records. */
public final class AisCleaner {

    static final long MAX_FUTURE_MS = Duration.ofMinutes(5).toMillis();
    static final long MAX_STALE_MS = Duration.ofHours(1).toMillis();

    private static final Pattern MMSI = Pattern.compile("\\d{9}");
    private static final Pattern IMO = Pattern.compile("\\d{7}");
    private static final Pattern SPACES = Pattern.compile("\\s+");

    private final JsonCodec codec = new JsonCodec();
    private final ObjectMapper mapper = new ObjectMapper();

    public CleanResult clean(String rawValue, RawRef ref, long kafkaTimestampMs) {
        RawEnvelope env;
        try {
            env = codec.fromJson(rawValue);
        } catch (RuntimeException e) {
            return new Quarantined(QuarantineReason.PARSE_ERROR, "envelope: " + rootMessage(e), null, kafkaTimestampMs, ref, rawValue);
        }
        try {
            return clean(env, ref);
        } catch (InvalidRecord e) {
            return new Quarantined(e.reason, e.getMessage(), env.mmsi(), env.receivedAtMs(), ref, env.payload());
        }
    }

    private CleanResult clean(RawEnvelope env, RawRef ref) {
        if (env.mmsi() == null || !MMSI.matcher(env.mmsi()).matches()) {
            throw new InvalidRecord(QuarantineReason.INVALID_MMSI, "mmsi=" + env.mmsi());
        }
        JsonNode p = parsePayload(env.payload());
        return switch (env.kind()) {
            case LOCATION -> position(env, p, ref);
            case METADATA -> staticInfo(env, p, ref);
            case STATUS -> throw new InvalidRecord(QuarantineReason.UNSUPPORTED_KIND, "kind=STATUS");
        };
    }

    private static Position position(RawEnvelope env, JsonNode p, RawRef ref) {
        long eventTimeMs = requiredLong(p, "time") * 1000;
        double lat = requiredDouble(p, "lat");
        double lon = requiredDouble(p, "lon");
        if (lat == 91 || lon == 181) {
            throw new InvalidRecord(QuarantineReason.POSITION_NOT_AVAILABLE, "lat=" + lat + " lon=" + lon);
        }
        if (lat < -90 || lat > 90) {
            throw new InvalidRecord(QuarantineReason.LAT_OUT_OF_RANGE, "lat=" + lat);
        }
        if (lon < -180 || lon > 180) {
            throw new InvalidRecord(QuarantineReason.LON_OUT_OF_RANGE, "lon=" + lon);
        }
        checkTime(eventTimeMs, env.receivedAtMs());

        Double sog = optionalDouble(p, "sog");
        Double cog = optionalDouble(p, "cog");
        Integer heading = optionalInt(p, "heading");
        Integer navStat = optionalInt(p, "navStat");
        Integer rot = optionalInt(p, "rot");
        return new Position(env.mmsi(), eventTimeMs, env.receivedAtMs(), lat, lon,
                sog == null || sog >= 102.3 ? null : sog,
                cog == null || cog >= 360 ? null : cog,
                heading == null || heading == 511 ? null : heading,
                navStat == null || navStat == 15 ? null : navStat,
                rot == null || rot == -128 ? null : rot,
                p.has("posAcc") && p.get("posAcc").isBoolean() ? p.get("posAcc").asBoolean() : null,
                ref);
    }

    private static StaticInfo staticInfo(RawEnvelope env, JsonNode p, RawRef ref) {
        long eventTimeMs = requiredLong(p, "timestamp");
        checkTime(eventTimeMs, env.receivedAtMs());

        Integer imo = optionalInt(p, "imo");
        String imoText = imo == null ? null : String.valueOf(imo);
        Integer type = optionalInt(p, "type");
        Integer draught = optionalInt(p, "draught");
        Integer eta = optionalInt(p, "eta");
        Eta decodedEta = eta == null ? null : Eta.decode(eta);

        return new StaticInfo(env.mmsi(), eventTimeMs, env.receivedAtMs(),
                normalizeText(optionalText(p, "name")),
                normalizeText(optionalText(p, "callSign")),
                imoText != null && IMO.matcher(imoText).matches() ? imoText : null,
                type == null || type == 0 ? null : type,
                normalizeText(optionalText(p, "destination")),
                decodedEta == null || decodedEta.allUnknown() ? null : decodedEta,
                draught == null || draught == 0 ? null : draught / 10.0,
                sumOrNull(optionalInt(p, "refA"), optionalInt(p, "refB")),
                sumOrNull(optionalInt(p, "refC"), optionalInt(p, "refD")),
                ref);
    }

    static String normalizeText(String text) {
        if (text == null) {
            return null;
        }
        String cleaned = SPACES.matcher(text.replace('@', ' ')).replaceAll(" ").trim().toUpperCase();
        return cleaned.isEmpty() ? null : cleaned;
    }

    private static void checkTime(long eventTimeMs, long receivedAtMs) {
        if (eventTimeMs > receivedAtMs + MAX_FUTURE_MS) {
            throw new InvalidRecord(QuarantineReason.FUTURE_TIMESTAMP, "event is " + (eventTimeMs - receivedAtMs) / 1000 + "s after receive");
        }
        if (eventTimeMs < receivedAtMs - MAX_STALE_MS) {
            throw new InvalidRecord(QuarantineReason.STALE_TIMESTAMP, "event is " + (receivedAtMs - eventTimeMs) / 1000 + "s before receive");
        }
    }

    private JsonNode parsePayload(String payload) {
        JsonNode node;
        try {
            node = mapper.readTree(payload);
        } catch (Exception e) {
            throw new InvalidRecord(QuarantineReason.PARSE_ERROR, "payload: " + rootMessage(e));
        }
        if (node == null || !node.isObject()) {
            throw new InvalidRecord(QuarantineReason.PARSE_ERROR, "payload is not a JSON object");
        }
        return node;
    }

    private static long requiredLong(JsonNode p, String field) {
        JsonNode v = required(p, field);
        if (!v.isIntegralNumber()) {
            throw new InvalidRecord(QuarantineReason.PARSE_ERROR, field + " is not an integer: " + v);
        }
        return v.asLong();
    }

    private static double requiredDouble(JsonNode p, String field) {
        JsonNode v = required(p, field);
        if (!v.isNumber()) {
            throw new InvalidRecord(QuarantineReason.PARSE_ERROR, field + " is not a number: " + v);
        }
        return v.asDouble();
    }

    private static JsonNode required(JsonNode p, String field) {
        JsonNode v = p.get(field);
        if (v == null || v.isNull()) {
            throw new InvalidRecord(QuarantineReason.MISSING_FIELD, field);
        }
        return v;
    }

    private static Double optionalDouble(JsonNode p, String field) {
        JsonNode v = p.get(field);
        return v != null && v.isNumber() ? v.asDouble() : null;
    }

    private static Integer optionalInt(JsonNode p, String field) {
        JsonNode v = p.get(field);
        return v != null && v.isIntegralNumber() && v.canConvertToInt() ? v.asInt() : null;
    }

    private static String optionalText(JsonNode p, String field) {
        JsonNode v = p.get(field);
        return v != null && v.isTextual() ? v.asText() : null;
    }

    private static Double sumOrNull(Integer a, Integer b) {
        int sum = (a == null ? 0 : a) + (b == null ? 0 : b);
        return sum == 0 ? null : (double) sum;
    }

    private static String rootMessage(Throwable e) {
        Throwable t = e;
        while (t.getCause() != null) {
            t = t.getCause();
        }
        String msg = t.getMessage();
        return msg == null ? t.getClass().getSimpleName() : msg.lines().findFirst().orElse(msg);
    }

    private static final class InvalidRecord extends RuntimeException {
        final QuarantineReason reason;

        InvalidRecord(QuarantineReason reason, String detail) {
            super(detail, null, false, false);
            this.reason = reason;
        }
    }
}
