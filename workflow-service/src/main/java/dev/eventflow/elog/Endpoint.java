package dev.eventflow.elog;

import java.util.Arrays;
import java.util.List;
import java.util.regex.Pattern;

public record Endpoint(String host, int port) {
    private static final Pattern ADDRESS = Pattern.compile(
            "(?:([a-zA-Z0-9][a-zA-Z0-9.-]*)|\\[([a-fA-F0-9:.]+)])[:]([0-9]{1,5})");

    public Endpoint {
        if (host == null || port < 1 || port > 65535) {
            throw new IllegalArgumentException("Invalid Elog endpoint");
        }
    }

    public static Endpoint parse(String input) {
        var match = ADDRESS.matcher(input.strip());
        if (!match.matches()) {
            throw new IllegalArgumentException("Elog endpoints must use host:port or [IPv6]:port");
        }
        String host = match.group(1) == null ? match.group(2) : match.group(1);
        return new Endpoint(host, Integer.parseInt(match.group(3)));
    }

    public static List<Endpoint> parseSeeds(String input) {
        if (input == null || input.isBlank()) {
            throw new IllegalArgumentException("EVENTFLOW_CONTROLLERS must contain at least one endpoint");
        }
        return Arrays.stream(input.split(",", -1)).map(Endpoint::parse).distinct().toList();
    }
}
