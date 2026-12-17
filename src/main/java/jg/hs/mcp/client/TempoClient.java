package jg.hs.mcp.client;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import jg.hs.mcp.config.MonitoringProperties;
import jg.hs.mcp.model.DiagnosticModels;
import jg.hs.mcp.model.TempoModels;
import jg.hs.mcp.util.TimeUtils;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
public class TempoClient {

    private final WebClient webClient;
    private final MonitoringProperties properties;
    private final ObjectMapper objectMapper;

    public TempoClient(
            @Qualifier("tempoWebClient") WebClient webClient,
            MonitoringProperties properties,
            ObjectMapper objectMapper) {
        this.webClient = webClient;
        this.properties = properties;
        this.objectMapper = objectMapper;
    }

    public Mono<DiagnosticModels.ComponentHealth> checkHealth() {
        return ClientSupport.checkHealth(webClient, properties.getTempo(), "tempo", "/ready");
    }

    public Mono<TempoModels.TraceSearchResult> searchTraces(
            String traceql,
            String serviceName,
            String minDuration,
            String maxDuration,
            String status,
            String start,
            String end,
            Integer limit) {
        if (!properties.getTempo().isEnabled()) {
            return Mono.just(new TempoModels.TraceSearchResult(
                    traceql, start, end, 0, 0, false, List.of(), "Tempo is disabled"));
        }

        Instant endInstant;
        Instant startInstant;
        String resolvedQuery;
        try {
            Duration defaultLookback = TimeUtils.parseDuration(
                    properties.getLimits().getDefaultLookback(), Duration.ofMinutes(15));
            endInstant = TimeUtils.parseTime(end, Instant.now());
            startInstant = TimeUtils.parseTime(start, endInstant.minus(defaultLookback));
            if (!startInstant.isBefore(endInstant)) {
                return Mono.just(new TempoModels.TraceSearchResult(
                        traceql, startInstant.toString(), endInstant.toString(),
                        0, 0, false, List.of(), "start must be before end"));
            }
            resolvedQuery = buildTraceQl(traceql, serviceName, minDuration, maxDuration, status);
        } catch (IllegalArgumentException e) {
            return Mono.just(new TempoModels.TraceSearchResult(
                    traceql, start, end, 0, 0, false, List.of(), e.getMessage()));
        }

        int effectiveLimit = limit != null && limit > 0
                ? Math.min(limit, 100)
                : properties.getLimits().getMaxSearchResults();

        String startSec = String.valueOf(startInstant.getEpochSecond());
        String endSec = String.valueOf(endInstant.getEpochSecond());

        return webClient.get()
                .uri(uriBuilder -> {
                    var b = uriBuilder.path("/api/search")
                            .queryParam("start", "{start}")
                            .queryParam("end", "{end}")
                            .queryParam("limit", "{limit}");
                    if (StringUtils.hasText(resolvedQuery)) {
                        b.queryParam("q", "{q}");
                        return b.build(startSec, endSec, String.valueOf(effectiveLimit), resolvedQuery);
                    }
                    return b.build(startSec, endSec, String.valueOf(effectiveLimit));
                })
                .retrieve()
                .bodyToMono(String.class)
                .map(body -> parseSearchResult(
                        resolvedQuery, startInstant.toString(), endInstant.toString(), effectiveLimit, body))
                .onErrorResume(ex -> Mono.just(new TempoModels.TraceSearchResult(
                        resolvedQuery, startInstant.toString(), endInstant.toString(),
                        0, 0, false, List.of(), ClientSupport.formatError(ex))));
    }

    public Mono<TempoModels.TraceDetailResult> getTrace(String traceId) {
        if (!properties.getTempo().isEnabled()) {
            return Mono.just(new TempoModels.TraceDetailResult(
                    traceId, null, null, null, 0, 0, false, List.of(), List.of(), "Tempo is disabled"));
        }
        if (!StringUtils.hasText(traceId)) {
            return Mono.just(new TempoModels.TraceDetailResult(
                    traceId, null, null, null, 0, 0, false, List.of(), List.of(), "traceId must not be empty"));
        }
        String cleanId = traceId.trim();
        return webClient.get()
                .uri("/api/traces/{traceId}", cleanId)
                .retrieve()
                .bodyToMono(String.class)
                .map(body -> parseTraceDetail(cleanId, body))
                .onErrorResume(ex -> Mono.just(new TempoModels.TraceDetailResult(
                        cleanId, null, null, null, 0, 0, false, List.of(), List.of(),
                        ClientSupport.formatError(ex))));
    }

    public Mono<TempoModels.TagValuesResult> getTagValues(String tag) {
        if (!properties.getTempo().isEnabled()) {
            return Mono.just(new TempoModels.TagValuesResult(
                    tag, 0, 0, false, List.of(), "Tempo is disabled"));
        }
        if (!StringUtils.hasText(tag)) {
            return getTags();
        }
        String cleanTag = tag.trim();
        return webClient.get()
                .uri("/api/v2/search/tag/{tag}/values", cleanTag)
                .retrieve()
                .bodyToMono(String.class)
                .map(body -> parseTagValues(cleanTag, body))
                .onErrorResume(ex -> webClient.get()
                        .uri("/api/search/tag/{tag}/values", cleanTag)
                        .retrieve()
                        .bodyToMono(String.class)
                        .map(body -> parseTagValues(cleanTag, body)))
                .onErrorResume(ex -> Mono.just(new TempoModels.TagValuesResult(
                        cleanTag, 0, 0, false, List.of(), ClientSupport.formatError(ex))));
    }

    public Mono<TempoModels.TagValuesResult> getTags() {
        if (!properties.getTempo().isEnabled()) {
            return Mono.just(new TempoModels.TagValuesResult(
                    "__tags__", 0, 0, false, List.of(), "Tempo is disabled"));
        }
        return webClient.get()
                .uri("/api/v2/search/tags")
                .retrieve()
                .bodyToMono(String.class)
                .map(this::parseTagsList)
                .onErrorResume(ex -> webClient.get()
                        .uri("/api/search/tags")
                        .retrieve()
                        .bodyToMono(String.class)
                        .map(this::parseTagsList))
                .onErrorResume(ex -> Mono.just(new TempoModels.TagValuesResult(
                        "__tags__", 0, 0, false, List.of(), ClientSupport.formatError(ex))));
    }

    private String buildTraceQl(
            String traceql, String serviceName, String minDuration, String maxDuration, String status) {
        if (StringUtils.hasText(traceql)) {
            return traceql.trim();
        }
        List<String> predicates = new ArrayList<>();
        if (StringUtils.hasText(serviceName)) {
            predicates.add("resource.service.name=\"" + TimeUtils.escapePromQlLabelValue(serviceName.trim()) + "\"");
        }
        if (StringUtils.hasText(status)) {
            String normalized = status.trim().toLowerCase(Locale.ROOT);
            if ("error".equals(normalized) || "ok".equals(normalized) || "unset".equals(normalized)) {
                predicates.add("status=" + normalized);
            } else {
                throw new IllegalArgumentException(
                        "Invalid TraceQL status: '" + status + "'. Expected 'error', 'ok', or 'unset'.");
            }
        }
        if (StringUtils.hasText(minDuration)) {
            predicates.add("duration>" + TimeUtils.sanitizeTraceQlDuration(minDuration));
        }
        if (StringUtils.hasText(maxDuration)) {
            predicates.add("duration<" + TimeUtils.sanitizeTraceQlDuration(maxDuration));
        }
        return predicates.isEmpty() ? "{}" : "{ " + String.join(" && ", predicates) + " }";
    }

    private TempoModels.TraceSearchResult parseSearchResult(
            String query, String start, String end, int limit, String body) {
        JsonNode root = objectMapper.readTree(body);
        JsonNode tracesNode = root.path("traces");
        List<TempoModels.TraceSummary> summaries = new ArrayList<>();
        int total = tracesNode.isArray() ? tracesNode.size() : 0;

        if (tracesNode.isArray()) {
            for (int i = 0; i < Math.min(total, limit); i++) {
                JsonNode t = tracesNode.get(i);
                String startTime = t.has("startTimeUnixNano")
                        ? ClientSupport.epochNanosToIso(t.path("startTimeUnixNano").asString(""))
                        : null;
                Double durationMs = t.path("durationMs").isNumber()
                        ? ClientSupport.round4(t.path("durationMs").asDouble())
                        : null;
                Integer matchedSpans = null;
                if (t.path("spanSets").isArray() && !t.path("spanSets").isEmpty()) {
                    int sum = 0;
                    for (JsonNode ss : t.path("spanSets")) {
                        sum += ss.path("matched").asInt(0);
                    }
                    matchedSpans = sum;
                }
                summaries.add(new TempoModels.TraceSummary(
                        t.path("traceID").asString(""),
                        t.path("rootServiceName").asString(""),
                        t.path("rootTraceName").asString(""),
                        startTime,
                        durationMs,
                        matchedSpans));
            }
        }
        return new TempoModels.TraceSearchResult(
                query, start, end, total, summaries.size(), total > limit, summaries, null);
    }

    private TempoModels.TraceDetailResult parseTraceDetail(String traceId, String body) {
        JsonNode root = objectMapper.readTree(body);
        JsonNode batches = root.path("batches");
        List<TimedSpan> timedSpans = new ArrayList<>();
        Set<String> services = new LinkedHashSet<>();

        long minStartNano = Long.MAX_VALUE;
        long maxEndNano = Long.MIN_VALUE;
        int errorSpans = 0;
        String rootService = null;
        String rootOperation = null;

        if (batches.isArray()) {
            for (JsonNode batch : batches) {
                Map<String, String> resourceAttrs = parseOtlpAttributes(batch.path("resource").path("attributes"));
                String serviceName = resourceAttrs.getOrDefault("service.name", "unknown");
                services.add(serviceName);

                JsonNode scopeSpans = batch.path("scopeSpans");
                if (!scopeSpans.isArray()) {
                    scopeSpans = batch.path("instrumentationLibrarySpans");
                }
                if (scopeSpans.isArray()) {
                    for (JsonNode scope : scopeSpans) {
                        JsonNode spanArr = scope.path("spans");
                        if (!spanArr.isArray()) {
                            continue;
                        }
                        for (JsonNode sp : spanArr) {
                            String spanId = sp.path("spanId").asString("");
                            String parentSpanId = sp.path("parentSpanId").asString("");
                            String name = sp.path("name").asString("");
                            String kind = sp.path("kind").asString("");
                            long startNano = parseNano(sp.path("startTimeUnixNano").asString("0"));
                            long endNano = parseNano(sp.path("endTimeUnixNano").asString("0"));
                            if (startNano > 0) {
                                minStartNano = Math.min(minStartNano, startNano);
                            }
                            if (endNano > 0) {
                                maxEndNano = Math.max(maxEndNano, endNano);
                            }
                            Double durationMs = (startNano > 0 && endNano >= startNano)
                                    ? ClientSupport.round4((endNano - startNano) / 1_000_000.0)
                                    : null;

                            JsonNode statusNode = sp.path("status");
                            String statusCode = normalizeStatusCode(statusNode.path("code").asString("UNSET"));
                            String statusMsg = statusNode.path("message").asString("");
                            if ("ERROR".equals(statusCode)) {
                                errorSpans++;
                            }

                            Map<String, String> attrs = selectKeyAttributes(parseOtlpAttributes(sp.path("attributes")));
                            if (parentSpanId.isEmpty() && rootService == null) {
                                rootService = serviceName;
                                rootOperation = name;
                            }
                            timedSpans.add(new TimedSpan(startNano, new TempoModels.SpanSummary(
                                    spanId,
                                    parentSpanId.isEmpty() ? null : parentSpanId,
                                    serviceName,
                                    name,
                                    kind,
                                    startNano > 0 ? ClientSupport.epochNanosToIso(String.valueOf(startNano)) : null,
                                    durationMs,
                                    statusCode,
                                    statusMsg.isEmpty() ? null : TimeUtils.truncate(statusMsg, 200),
                                    attrs)));
                        }
                    }
                }
            }
        }

        timedSpans.sort(Comparator.comparingLong(TimedSpan::startNano));
        List<TempoModels.SpanSummary> spans = timedSpans.stream().map(TimedSpan::span).toList();

        if (rootService == null && !spans.isEmpty()) {
            rootService = spans.get(0).service();
            rootOperation = spans.get(0).name();
        }

        Double totalDurationMs = (minStartNano < Long.MAX_VALUE && maxEndNano >= minStartNano)
                ? ClientSupport.round4((maxEndNano - minStartNano) / 1_000_000.0)
                : null;

        int maxSpans = properties.getLimits().getMaxSpansPerTrace();
        boolean truncated = spans.size() > maxSpans;
        List<TempoModels.SpanSummary> limited = truncated ? spans.subList(0, maxSpans) : spans;

        return new TempoModels.TraceDetailResult(
                traceId,
                rootService,
                rootOperation,
                totalDurationMs,
                spans.size(),
                errorSpans,
                truncated,
                new ArrayList<>(services),
                limited,
                null);
    }

    private Map<String, String> parseOtlpAttributes(JsonNode attrsNode) {
        Map<String, String> map = new LinkedHashMap<>();
        if (attrsNode != null && attrsNode.isArray()) {
            for (JsonNode attr : attrsNode) {
                String key = attr.path("key").asString("");
                JsonNode val = attr.path("value");
                if (!key.isEmpty() && val.isObject()) {
                    if (val.has("stringValue")) {
                        map.put(key, val.path("stringValue").asString(""));
                    } else if (val.has("intValue")) {
                        map.put(key, val.path("intValue").asString(""));
                    } else if (val.has("doubleValue")) {
                        map.put(key, val.path("doubleValue").asString(""));
                    } else if (val.has("boolValue")) {
                        map.put(key, String.valueOf(val.path("boolValue").asBoolean()));
                    }
                }
            }
        }
        return map;
    }

    private Map<String, String> selectKeyAttributes(Map<String, String> all) {
        Map<String, String> result = new LinkedHashMap<>();
        int count = 0;
        for (Map.Entry<String, String> entry : all.entrySet()) {
            if (count >= 12) {
                break;
            }
            result.put(entry.getKey(), TimeUtils.truncate(entry.getValue(), 160));
            count++;
        }
        return result;
    }

    private String normalizeStatusCode(String code) {
        if (code == null) {
            return "UNSET";
        }
        return switch (code.toUpperCase(Locale.ROOT)) {
            case "2", "STATUS_CODE_ERROR", "ERROR" -> "ERROR";
            case "1", "STATUS_CODE_OK", "OK" -> "OK";
            default -> "UNSET";
        };
    }

    private long parseNano(String value) {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    private TempoModels.TagValuesResult parseTagValues(String tag, String body) {
        JsonNode root = objectMapper.readTree(body);
        JsonNode arr = root.path("tagValues");
        List<String> values = new ArrayList<>();
        if (arr.isArray()) {
            for (JsonNode n : arr) {
                if (n.isObject() && n.has("value")) {
                    values.add(n.path("value").asString(""));
                } else {
                    values.add(n.asString(""));
                }
            }
        }
        Collections.sort(values);
        int cap = 200;
        boolean truncated = values.size() > cap;
        List<String> limited = truncated ? values.subList(0, cap) : values;
        return new TempoModels.TagValuesResult(tag, values.size(), limited.size(), truncated, limited, null);
    }

    private TempoModels.TagValuesResult parseTagsList(String body) {
        JsonNode root = objectMapper.readTree(body);
        List<String> values = new ArrayList<>();
        if (root.has("scopes") && root.path("scopes").isArray()) {
            for (JsonNode scope : root.path("scopes")) {
                String prefix = scope.path("name").asString("");
                JsonNode tags = scope.path("tags");
                if (tags.isArray()) {
                    for (JsonNode t : tags) {
                        String name = t.asString("");
                        values.add(prefix.isEmpty() || "intrinsic".equals(prefix) ? name : prefix + "." + name);
                    }
                }
            }
        } else if (root.has("tagNames") && root.path("tagNames").isArray()) {
            for (JsonNode t : root.path("tagNames")) {
                values.add(t.asString(""));
            }
        }
        Collections.sort(values);
        int cap = 200;
        boolean truncated = values.size() > cap;
        List<String> limited = truncated ? values.subList(0, cap) : values;
        return new TempoModels.TagValuesResult("__tags__", values.size(), limited.size(), truncated, limited, null);
    }

    private record TimedSpan(long startNano, TempoModels.SpanSummary span) {
    }
}