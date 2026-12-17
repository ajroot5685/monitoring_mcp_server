package jg.hs.mcp;


import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import jg.hs.mcp.util.TimeUtils;
import org.junit.jupiter.api.Test;

class TimeUtilsTest {

    @Test
    void parsesRelativeIsoAndEpochTimes() {
        Instant now = Instant.now();

        Instant rel = TimeUtils.parseTime("now-15m", now);
        assertThat(Duration.between(rel, Instant.now()).toMinutes()).isBetween(14L, 16L);

        Instant shortRel = TimeUtils.parseTime("2h", now);
        assertThat(Duration.between(shortRel, Instant.now()).toMinutes()).isBetween(119L, 121L);

        Instant iso = TimeUtils.parseTime("2026-12-17T10:00:00Z", now);
        assertThat(iso).isEqualTo(Instant.parse("2026-12-17T10:00:00Z"));

        Instant epochSec = TimeUtils.parseTime("1700000000", now);
        assertThat(epochSec).isEqualTo(Instant.ofEpochSecond(1700000000L));

        Instant epochMillis = TimeUtils.parseTime("1700000000000", now);
        assertThat(epochMillis).isEqualTo(Instant.ofEpochMilli(1700000000000L));

        Instant epochNanos = TimeUtils.parseTime("1700000000123456789", now);
        assertThat(epochNanos).isEqualTo(
                Instant.ofEpochSecond(1700000000L, 123456789L)
        );
    }

    @Test
    void validatesPromQLWindowAndAutoStep() {
        assertThat(TimeUtils.sanitizePromQlWindow(null, "5m"))
                .isEqualTo("5m");

        assertThat(TimeUtils.sanitizePromQlWindow("1h", "5m"))
                .isEqualTo("1h");

        assertThatThrownBy(() -> TimeUtils.sanitizePromQlWindow("5m; drop", "5m"))
                .isInstanceOf(IllegalArgumentException.class);

        assertThat(TimeUtils.sanitizeTraceQlDuration("250ms"))
                .isEqualTo("250ms");

        assertThat(TimeUtils.sanitizeTraceQlDuration("1.5s"))
                .isEqualTo("1.5s");

        assertThatThrownBy(() -> TimeUtils.sanitizeTraceQlDuration("200ms && status=error"))
                .isInstanceOf(IllegalArgumentException.class);

        Instant end = Instant.parse("2026-12-17T12:00:00Z");

        assertThat(TimeUtils.calculateAutoStep(
                end.minusSeconds(900), end, 30
        )).isEqualTo("30s");

        assertThat(TimeUtils.calculateAutoStep(
                end.minus(Duration.ofHours(6)), end, 30
        )).isEqualTo("12m");
    }

    @Test
    void escapesLabelsRegexAndTruncatesStrings() {
        assertThat(TimeUtils.escapePromQlLabelValue("a\"b\\c"))
                .isEqualTo("a\\\"b\\\\c");

        assertThat(TimeUtils.escapePromQlRegexLiteral("172.20.0.1:9100"))
                .isEqualTo("172\\\\.20\\\\.0\\\\.1:9100");

        assertThat(TimeUtils.escapePromQlRegexLiteral("app[v1](a+b)"))
                .isEqualTo("app\\\\[v1\\\\]\\\\(a\\\\+b\\\\)");

        assertThat(TimeUtils.truncate("hello world", 8))
                .isEqualTo("hello...");

        assertThat(TimeUtils.truncate("short", 10))
                .isEqualTo("short");
    }
}
