package dev.maritime.common.ais;

/** Decoded AIS ETA. Each part is null when not available; there is no year in AIS. */
public record Eta(Integer month, Integer day, Integer hour, Integer minute) {

    public static Eta decode(int packed) {
        int minute = packed & 63;
        int hour = (packed >> 6) & 31;
        int day = (packed >> 11) & 31;
        int month = (packed >> 16) & 15;
        return new Eta(
                month == 0 || month > 12 ? null : month,
                day == 0 ? null : day,
                hour >= 24 ? null : hour,
                minute >= 60 ? null : minute);
    }

    public boolean allUnknown() {
        return month == null && day == null && hour == null && minute == null;
    }
}
