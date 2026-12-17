package jg.hs.mcp.client;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import jg.hs.mcp.config.MonitoringProperties;
import jg.hs.mcp.model.DiagnosticModels.ComponentHealth;
import jg.hs.mcp.model.LokiModels;
import jg.hs.mcp.util.TimeUtils;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
public class LokiClient {

    private final WebClient webClient;
    private final MonitoringProperties properties;
    private final ObjectMapper objectMapper;

    public LokiClient(
            @Qualifier("lokiWebClient") WebClient webClient,
            MonitoringProperties properties,
            ObjectMapper objectMapper) {
        this.webClient = webClient;
        this.properties = properties;
        this.objectMapper = objectMapper;
    }

    public Mono<ComponentHealth> checkHealth() {
        return ClientSupport.checkHealth(webClient, properties.getLoki(), "loki", "/ready");
    }

    public Mono<LokiModels.LogQueryResult> queryRange(
            String logql, String start, String end, Integer limit, String direction) {
        if (!properties.getLoki().isEnabled()) {
            return Mono.just(new LokiModels.LogQueryResult(
                    logql, null, start, end, 0, false, List.of(), List.of(), "Loki is disabled"));
        }
        if (!StringUtils.hasText(logql)) {
            return Mono.just(new LokiModels.LogQueryResult(
                    logql, null, start, end, 0, false, List.of(), List.of(), "LogQL query must not be empty"));
        }
        Instant endInstant;
        Instant startInstant;
        try {
            Duration defaultLookback = TimeUtils.parseDuration(
                    properties.getLimits().getDefaultLookback(), Duration.ofMinutes(15));
            endInstant = TimeUtils.parseTime(end, Instant.now());
            startInstant = TimeUtils.parseTime(start, endInstant.minus(defaultLookback));
            if (!startInstant.isBefore(endInstant)) {
                return Mono.just(new LokiModels.LogQueryResult(
                        logql, null, startInstant.toString(), endInstant.toString(),
                        0, false, List.of(), List.of(), "start must be before end"));
            }
        } catch (IllegalArgumentException e) {
            return Mono.just(new LokiModels.LogQueryResult(
                    logql, null, start, end, 0, false, List.of(), List.of(), e.getMessage()));
        }

        int hardMax = Math.max(properties.getLimits().getMaxLogLines(), 500);
        int effectiveLimit = limit != null && limit > 0
                ? Math.min(limit, hardMax)
                : properties.getLimits().getMaxLogLines();
        String resolvedDirection = "forward".equalsIgnoreCase(direction) ? "forward" : "backward";

        String startNs = TimeUtils.toEpochNanosString(startInstant);
        String endNs = TimeUtils.toEpochNanosString(endInstant);

        return webClient.get()
                .uri(uriBuilder -> uriBuilder.path("/loki/api/v1/query_range")
                        .queryParam("query", "{query}")
                        .queryParam("start", "{start}")
                        .queryParam("end", "{end}")
                        .queryParam("limit", "{limit}")
                        .queryParam("direction", "{direction}")
                        .build(logql, startNs, endNs, String.valueOf(effectiveLimit), resolvedDirection))
                .retrieve()
                .bodyToMono(String.class)
                .map(body -> parseQueryRange(
                        logql, startInstant.toString(), endInstant.toString(), effectiveLimit, resolvedDirection, body))
                .onErrorResume(ex -> Mono.just(new LokiModels.LogQueryResult(
                        logql, null, startInstant.toString(), endInstant.toString(),
                        0, false, List.of(), List.of(), ClientSupport.formatError(ex))));
    }

    public Mono<LokiModels.LabelValuesResult> getLabels(String start, String end) {
        if (!properties.getLoki().isEnabled()) {
            return Mono.just(new LokiModels.LabelValuesResult(
                    "__labels__", 0, 0, false, List.of(), "Loki is disabled"));
        }
        Instant endInstant;
        Instant startInstant;
        try {
            endInstant = TimeUtils.parseTime(end, Instant.now());
            startInstant = TimeUtils.parseTime(start, endInstant.minus(Duration.ofHours(6)));
            if (!startInstant.isBefore(endInstant)) {
                return Mono.just(new LokiModels.LabelValuesResult(
                        "__labels__", 0, 0, false, List.of(), "start must be before end"));
            }
        } catch (IllegalArgumentException e) {
            return Mono.just(new LokiModels.LabelValuesResult(
                    "__labels__", 0, 0, false, List.of(), e.getMessage()));
        }
        String startNs = TimeUtils.toEpochNanosString(startInstant);
        String endNs = TimeUtils.toEpochNanosString(endInstant);

        return webClient.get()
                .uri(uriBuilder -> uriBuilder.path("/loki/api/v1/labels")
                        .queryParam("start", "{start}")
                        .queryParam("end", "{end}")
                        .build(startNs, endNs))
                .retrieve()
                .bodyToMono(String.class)
                .map(body -> parseLabelResponse("__labels__", body))
                .onErrorResume(ex -> Mono.just(new LokiModels.LabelValuesResult(
                        "__labels__", 0, 0, false, List.of(), ClientSupport.formatError(ex))));
    }

    public Mono<LokiModels.LabelValuesResult> getLabelValues(String label, String start, String end) {
        if (!properties.getLoki().isEnabled()) {
            return Mono.just(new LokiModels.LabelValuesResult(
                    label, 0, 0, false, List.of(), "Loki is disabled"));
        }
        if (!StringUtils.hasText(label)) {
            return getLabels(start, end);
        }
        Instant endInstant;
        Instant startInstant;
        try {
            endInstant = TimeUtils.parseTime(end, Instant.now());
            startInstant = TimeUtils.parseTime(start, endInstant.minus(Duration.ofHours(6)));
            if (!startInstant.isBefore(endInstant)) {
                return Mono.just(new LokiModels.LabelValuesResult(
                        label, 0, 0, false, List.of(), "start must be before end"));
            }
        } catch (IllegalArgumentException e) {
            return Mono.just(new LokiModels.LabelValuesResult(
                    label, 0, 0, false, List.of(), e.getMessage()));
        }
        String startNs = TimeUtils.toEpochNanosString(startInstant);
        String endNs = TimeUtils.toEpochNanosString(endInstant);

        return webClient.get()
                .uri(uriBuilder -> uriBuilder.path("/loki/api/v1/label/{label}/values")
                        .queryParam("start", "{start}")
                        .queryParam("end", "{end}")
                        .build(label.trim(), startNs, endNs))
                .retrieve()
                .bodyToMono(String.class)
                .map(body -> parseLabelResponse(label.trim(), body))
                .onErrorResume(ex -> Mono.just(new LokiModels.LabelValuesResult(
                        label, 0, 0, false, List.of(), ClientSupport.formatError(ex))));
    }

    private LokiModels.LogQueryResult parseQueryRange(
            String logql, String start, String end, int limit, String direction, String body) {
        JsonNode root = objectMapper.readTree(body);
        if (!"success".equals(root.path("status").asString(""))) {
            return new LokiModels.LogQueryResult(
                    logql, null, start, end, 0, false, List.of(), List.of(),
                    root.path("error").asString("Loki query failed"));
        }
        JsonNode data = root.path("data");
        String resultType = data.path("resultType").asString("");
        JsonNode result = data.path("result");

        if ("streams".equals(resultType)) {
            int maxLineLen = properties.getLimits().getMaxLogLineLength();
            List<TimedLogEntry> timedEntries = new ArrayList<>();
            if (result.isArray()) {
                for (JsonNode stream : result) {
                    Map<String, String> labels = ClientSupport.toStringMap(stream.path("stream"));
                    JsonNode values = stream.path("values");
                    if (values.isArray()) {
                        for (JsonNode pair : values) {
                            if (pair.isArray() && pair.size() >= 2) {
                                String rawNanos = pair.get(0).asString("");
                                long epochNanos = parseLongOrZero(rawNanos);
                                String ts = ClientSupport.epochNanosToIso(rawNanos);
                                String line = TimeUtils.truncate(pair.get(1).asString(""), maxLineLen);
                                timedEntries.add(
                                        new TimedLogEntry(epochNanos, new LokiModels.LogEntry(ts, labels, line)));
                            }
                        }
                    }
                }
            }
            Comparator<TimedLogEntry> comp = Comparator.comparingLong(TimedLogEntry::epochNanos);
            if ("backward".equalsIgnoreCase(direction)) {
                comp = comp.reversed();
            }
            timedEntries.sort(comp);
            boolean truncated = timedEntries.size() >= limit;
            List<LokiModels.LogEntry> entries = timedEntries.stream()
                    .limit(limit)
                    .map(TimedLogEntry::entry)
                    .toList();
            return new LokiModels.LogQueryResult(
                    logql, resultType, start, end, entries.size(), truncated, entries, List.of(), null);
        }

        if ("matrix".equals(resultType)) {
            int maxSeries = properties.getLimits().getMaxSeries();
            List<LokiModels.MetricSeries> series = new ArrayList<>();
            int total = result.isArray() ? result.size() : 0;
            if (result.isArray()) {
                for (int i = 0; i < Math.min(total, maxSeries); i++) {
                    JsonNode s = result.get(i);
                    Map<String, String> labels = ClientSupport.toStringMap(s.path("metric"));
                    JsonNode values = s.path("values");
                    double min = Double.POSITIVE_INFINITY;
                    double max = Double.NEGATIVE_INFINITY;
                    double sum = 0.0;
                    int count = 0;
                    Double latest = null;
                    if (values.isArray()) {
                        for (JsonNode pair : values) {
                            if (pair.isArray() && pair.size() >= 2) {
                                Double v = ClientSupport.parseDoubleOrNull(pair.get(1).asString(""));
                                if (v != null) {
                                    min = Math.min(min, v);
                                    max = Math.max(max, v);
                                    sum += v;
                                    count++;
                                    latest = v;
                                }
                            }
                        }
                    }
                    series.add(new LokiModels.MetricSeries(
                            labels,
                            count > 0 ? ClientSupport.round4(min) : null,
                            count > 0 ? ClientSupport.round4(max) : null,
                            count > 0 ? ClientSupport.round4(sum / count) : null,
                            latest != null ? ClientSupport.round4(latest) : null));
                }
            }
            return new LokiModels.LogQueryResult(
                    logql, resultType, start, end, series.size(), total > maxSeries, List.of(), series, null);
        }

        return new LokiModels.LogQueryResult(
                logql, resultType, start, end, 0, false, List.of(), List.of(), null);
    }

    private LokiModels.LabelValuesResult parseLabelResponse(String label, String body) {
        JsonNode root = objectMapper.readTree(body);
        if (!"success".equals(root.path("status").asString(""))) {
            return new LokiModels.LabelValuesResult(
                    label, 0, 0, false, List.of(), root.path("error").asString("Failed to query Loki labels"));
        }
        JsonNode data = root.path("data");
        List<String> values = new ArrayList<>();
        if (data.isArray()) {
            for (JsonNode n : data) {
                values.add(n.asString(""));
            }
        }
        Collections.sort(values);
        int cap = 200;
        boolean truncated = values.size() > cap;
        List<String> limited = truncated ? values.subList(0, cap) : values;
        return new LokiModels.LabelValuesResult(label, values.size(), limited.size(), truncated, limited, null);
    }

    private static long parseLongOrZero(String value) {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    private record TimedLogEntry(long epochNanos, LokiModels.LogEntry entry) {
    }
}