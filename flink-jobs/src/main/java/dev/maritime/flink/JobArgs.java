package dev.maritime.flink;

import java.util.HashMap;
import java.util.Map;

/** Parses {@code --key value} job arguments. */
public final class JobArgs {

    private final Map<String, String> values = new HashMap<>();

    private JobArgs() {}

    public static JobArgs parse(String[] argv) {
        var args = new JobArgs();
        for (int i = 0; i < argv.length; i += 2) {
            if (!argv[i].startsWith("--") || i + 1 >= argv.length) {
                throw new IllegalArgumentException("Expected --key value pairs, got: " + String.join(" ", argv));
            }
            args.values.put(argv[i].substring(2), argv[i + 1]);
        }
        return args;
    }

    public String get(String key, String defaultValue) {
        return values.getOrDefault(key, defaultValue);
    }

    public String bootstrapServers() {
        return get("bootstrap-servers", System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
    }
}
