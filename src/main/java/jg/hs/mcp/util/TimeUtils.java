package jg.hs.mcp.util;

import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.util.StringUtils;

public final class TimeUtils {

    private static final Pattern RELATIVE_PATTERN = Pattern.compile("^(?:now-)?(\\d+)([smhdw])$",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern DURATION_PATTERN = Pattern.compile("^(\\d+)([smhdw])$",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern TRACEQL_DURATION_PATTERN = Pattern.compile(
            "^\\d+(?:\\.\\d+)?(?:ns|us|μs|µs|ms|s|m|h)$");
    private static final Pattern REGEX_META_CHARS = Pattern.compile("([\\\\.^$|?*+()\\[\\]{}])");

    private TimeUtils() {
    }

    public static Instant parseTime(String input, Instant defaultValue) {
        if (!StringUtils.hasText(input)) {
            return defaultValue;
        }
        String trimmed = input.trim();
        if ("now".equalsIgnoreCase(trimmed)) {
            return Instant.now();
        }
        Matcher rel = RELATIVE_PATTERN.matcher(trimmed);
        if (rel.matches()) {
            long amount = Long.parseLong(rel.group(1));
            Duration d = toDuration(amount, rel.group(2).toLowerCase(Locale.ROOT));
            return Instant.now().minus(d);
        }
        if (trimmed.matches("^\\d+$")) {
            long val = Long.parseLong(trimmed);
            if (val > 1_000_000_000_000_000L) {
                return Instant.ofEpochSecond(val / 1_000_000_000L, val % 1_000_000_000L);
            }
            if (val > 1_000_000_000_000L) {
                return Instant.ofEpochMilli(val);
            }
            return Instant.ofEpochSecond(val);
        }
        if (trimmed.matches("^\\d+\\.\\d+$")) {
            double val = Double.parseDouble(trimmed);
            long secs = (long) val;
            long nanos = (long) ((val - secs) * 1_000_000_000L);
            return Instant.ofEpochSecond(secs, nanos);
        }
        try {
            return Instant.parse(trimmed);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("Unsupported time format: '" + input
                    + "'. Use ISO-8601 (e.g. 2026-12-01T10:00:00Z), relative (e.g. now, 15m, now-1h, 24h), or Unix epoch seconds.");
        }
    }

    public static Duration parseDuration(String input, Duration defaultValue) {
        if (!StringUtils.hasText(input)) {
            return defaultValue;
        }
        String trimmed = input.trim();
        Matcher m = DURATION_PATTERN.matcher(trimmed);
        if (m.matches()) {
            return toDuration(Long.parseLong(m.group(1)), m.group(2).toLowerCase(Locale.ROOT));
        }
        try {
            return Duration.parse(trimmed);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException(
                    "Unsupported duration format: '" + input + "'. Use e.g. 30s, 5m, 1h, 24h, 7d.");
        }
    }

    public static String sanitizePromQlWindow(String window, String defaultWindow) {
        String candidate = StringUtils.hasText(window) ? window.trim() : defaultWindow;
        if (!DURATION_PATTERN.matcher(candidate).matches()) {
            throw new IllegalArgumentException(
                    "Invalid PromQL window: '" + candidate + "'. Expected format like 1m, 5m, 15m, 1h, 24h.");
        }
        return candidate;
    }

    public static String calculateAutoStep(Instant start, Instant end, int targetPoints) {
        long rangeSeconds = Math.max(1, end.getEpochSecond() - start.getEpochSecond());
        long stepSeconds = Math.max(15, rangeSeconds / Math.max(10, targetPoints));
        if (stepSeconds < 60) {
            return stepSeconds + "s";
        }
        if (stepSeconds < 3600) {
            return Math.max(1, stepSeconds / 60) + "m";
        }
        return Math.max(1, stepSeconds / 3600) + "h";
    }

    public static String toEpochNanosString(Instant instant) {
        return String.valueOf(instant.getEpochSecond() * 1_000_000_000L + instant.getNano());
    }

    public static String escapePromQlLabelValue(String value) {
        if (value == null) {
            return "";
        }
        return value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }

    public static String escapePromQlRegexLiteral(String value) {
        if (value == null) {
            return "";
        }
        String regexEscaped = REGEX_META_CHARS.matcher(value).replaceAll("\\\\$1");
        return escapePromQlLabelValue(regexEscaped);
    }

    public static String sanitizeTraceQlDuration(String duration) {
        String trimmed = duration.trim();
        if (!TRACEQL_DURATION_PATTERN.matcher(trimmed).matches()) {
            throw new IllegalArgumentException(
                    "Invalid TraceQL duration: '" + duration + "'. Expected format like 200ms, 1.5s, 2m.");
        }
        return trimmed;
    }

    public static String truncate(String text, int maxLength) {
        if (text == null || text.length() <= maxLength) {
            return text;
        }
        if (maxLength <= 3) {
            return text.substring(0, Math.max(0, maxLength));
        }
        return text.substring(0, maxLength - 3) + "...";
    }

    private static Duration toDuration(long amount, String unit) {
        return switch (unit) {
            case "s" -> Duration.ofSeconds(amount);
            case "m" -> Duration.ofMinutes(amount);
            case "h" -> Duration.ofHours(amount);
            case "d" -> Duration.ofDays(amount);
            case "w" -> Duration.ofDays(amount * 7);
            default -> throw new IllegalArgumentException("Unsupported duration unit: " + unit);
        };
    }
}
