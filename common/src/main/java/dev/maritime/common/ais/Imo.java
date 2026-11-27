package dev.maritime.common.ais;

import java.util.regex.Pattern;

/** IMO number parsing and check-digit validation. */
public final class Imo {

    private static final Pattern SEVEN_DIGITS = Pattern.compile("\\d{7}");

    private Imo() {}

    /** Seven-digit IMO from forms like "IMO 9543756" or "9543756", or null. */
    public static String normalize(String raw) {
        if (raw == null) {
            return null;
        }
        String digits = raw.toUpperCase().replace("IMO", "").replaceAll("[\\s-]", "");
        return SEVEN_DIGITS.matcher(digits).matches() ? digits : null;
    }

    public static boolean isValid(String imo) {
        if (imo == null || !SEVEN_DIGITS.matcher(imo).matches()) {
            return false;
        }
        int sum = 0;
        for (int i = 0; i < 6; i++) {
            sum += (imo.charAt(i) - '0') * (7 - i);
        }
        return sum % 10 == imo.charAt(6) - '0';
    }
}
