package dev.maritime.common.ais;

/** Why a raw record was rejected by the cleaning job. */
public enum QuarantineReason {
    PARSE_ERROR,
    MISSING_FIELD,
    UNSUPPORTED_KIND,
    INVALID_MMSI,
    POSITION_NOT_AVAILABLE,
    LAT_OUT_OF_RANGE,
    LON_OUT_OF_RANGE,
    FUTURE_TIMESTAMP,
    STALE_TIMESTAMP,
    OUT_OF_ORDER,
    DUPLICATE,
    IMPOSSIBLE_JUMP
}
