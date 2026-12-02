package dev.maritime.common.ais;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/** Flag country from an MMSI's Maritime Identification Digits (ITU MID table). */
public final class Flags {

    private static final Map<String, String> BY_MID = load();

    private Flags() {}

    public static String fromMmsi(String mmsi) {
        if (mmsi == null || mmsi.length() != 9) {
            return null;
        }
        return BY_MID.get(mmsi.substring(0, 3));
    }

    private static Map<String, String> load() {
        var in = Flags.class.getResourceAsStream("/dev/maritime/common/mid.csv");
        if (in == null) {
            throw new IllegalStateException("mid.csv missing from classpath");
        }
        Map<String, String> map = new HashMap<>();
        try (var reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            reader.lines().skip(1).forEach(line -> {
                int comma = line.indexOf(',');
                map.put(line.substring(0, comma), line.substring(comma + 1).replace("\"", ""));
            });
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return map;
    }
}
