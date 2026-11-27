package dev.maritime.common.ais;

import java.util.Arrays;
import java.util.Set;
import java.util.regex.Pattern;

/** Normalizes vessel names for comparison: uppercase, no punctuation, no type prefixes like MT or M/V. */
public final class VesselNames {

    private static final Pattern NON_ALNUM = Pattern.compile("[^\\p{L}\\p{N}]+");
    private static final Set<String> PREFIXES = Set.of("MT", "MV", "MS", "MY", "SS");
    private static final Set<String> SPLIT_PREFIX_SECOND = Set.of("T", "V", "S", "Y");

    private VesselNames() {}

    public static String normalize(String name) {
        if (name == null) {
            return null;
        }
        String[] tokens = NON_ALNUM.matcher(name.toUpperCase()).replaceAll(" ").trim().split(" ");
        int start = 0;
        if (tokens.length > 1 && PREFIXES.contains(tokens[0])) {
            start = 1;
        } else if (tokens.length > 2 && tokens[0].equals("M") && SPLIT_PREFIX_SECOND.contains(tokens[1])) {
            start = 2;
        }
        String result = String.join(" ", Arrays.copyOfRange(tokens, start, tokens.length));
        return result.isEmpty() ? null : result;
    }
}
