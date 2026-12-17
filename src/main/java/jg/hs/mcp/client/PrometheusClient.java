package jg.hs.mcp.client;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import jg.hs.mcp.config.MonitoringProperties;
import jg.hs.mcp.model.DiagnosticModels;
import jg.hs.mcp.model.PrometheusModels;
import jg.hs.mcp.util.TimeUtils;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
public class PrometheusClient {

    private final WebClient webClient;
    private final MonitoringProperties properties;
    private final ObjectMapper objectMapper;

    public PrometheusClient(
            @Qualifier("prometheusWebClient") WebClient webClient,
            MonitoringProperties properties,
            ObjectMapper objectMapper) {
        this.webClient = webClient;
        this.properties = properties;
        this.objectMapper = objectMapper;
    }

    public Mono<DiagnosticModels.ComponentHealth> checkHealth() {
        return ClientSupport.checkHealth(webClient, properties.getPrometheus(), "prometheus", "/-/ready");
    }

    public Mono<PrometheusModels.InstantQueryResult> query(String promql, String time) {
        if (!properties.getPrometheus().isEnabled()) {
            return Mono.just(new PrometheusModels.InstantQueryResult(
                    promql, null, 0, 0, false, List.of(), "Prometheus is disabled"));
        }
        if (!StringUtils.hasText(promql)) {
            return Mono.just(new PrometheusModels.InstantQueryResult(
                    promql, null, 0, 0, false, List.of(), "PromQL query must not be empty"));
        }
        String resolvedTime;
        try {
            resolvedTime = StringUtils.hasText(time)
                    ? String.valueOf(TimeUtils.parseTime(time, Instant.now()).getEpochSecond())
                    : null;
        } catch (IllegalArgumentException e) {
            return Mono.just(new PrometheusModels.InstantQueryResult(
                    promql, null, 0, 0, false, List.of(), e.getMessage()));
        }

        return webClient.get()
                .uri(uriBuilder -> {
                    var b = uriBuilder.path("/api/v1/query").queryParam("query", "{query}");
                    if (resolvedTime != null) {
                        b.queryParam("time", "{time}");
                        return b.build(promql, resolvedTime);
                    }
                    return b.build(promql);
                })
                .retrieve()
                .bodyToMono(String.class)
                .map(body -> parseInstantQuery(promql, body))
                .onErrorResume(ex -> Mono.just(new PrometheusModels.InstantQueryResult(
                        promql, null, 0, 0, false, List.of(), ClientSupport.formatError(ex))));
    }

    public Mono<PrometheusModels.RangeQueryResult> queryRange(String promql, String start, String end, String step) {
        if (!properties.getPrometheus().isEnabled()) {
            return Mono.just(new PrometheusModels.RangeQueryResult(
                    promql, start, end, step, 0, 0, false, List.of(), "Prometheus is disabled"));
        }
        if (!StringUtils.hasText(promql)) {
            return Mono.just(new PrometheusModels.RangeQueryResult(
                    promql, start, end, step, 0, 0, false, List.of(), "PromQL query must not be empty"));
        }
        Instant endInstant;
        Instant startInstant;
        String resolvedStep;
        try {
            Duration defaultLookback = TimeUtils.parseDuration(
                    properties.getLimits().getDefaultLookback(), Duration.ofMinutes(15));
            endInstant = TimeUtils.parseTime(end, Instant.now());
            startInstant = TimeUtils.parseTime(start, endInstant.minus(defaultLookback));
            if (!startInstant.isBefore(endInstant)) {
                return Mono.just(new PrometheusModels.RangeQueryResult(
                        promql, startInstant.toString(), endInstant.toString(), step,
                        0, 0, false, List.of(), "start must be before end"));
            }
            resolvedStep = StringUtils.hasText(step)
                    ? step.trim()
                    : TimeUtils.calculateAutoStep(startInstant, endInstant,
                            properties.getLimits().getMaxSamplePointsPerSeries());
        } catch (IllegalArgumentException e) {
            return Mono.just(new PrometheusModels.RangeQueryResult(
                    promql, start, end, step, 0, 0, false, List.of(), e.getMessage()));
        }

        String startSec = String.valueOf(startInstant.getEpochSecond());
        String endSec = String.valueOf(endInstant.getEpochSecond());

        return webClient.get()
                .uri(uriBuilder -> uriBuilder.path("/api/v1/query_range")
                        .queryParam("query", "{query}")
                        .queryParam("start", "{start}")
                        .queryParam("end", "{end}")
                        .queryParam("step", "{step}")
                        .build(promql, startSec, endSec, resolvedStep))
                .retrieve()
                .bodyToMono(String.class)
                .map(body -> parseRangeQuery(promql, startInstant.toString(), endInstant.toString(), resolvedStep,
                        body))
                .onErrorResume(ex -> Mono.just(new PrometheusModels.RangeQueryResult(
                        promql, startInstant.toString(), endInstant.toString(), resolvedStep,
                        0, 0, false, List.of(), ClientSupport.formatError(ex))));
    }

    public Mono<PrometheusModels.ScrapeTargetsResult> getTargets(String state) {
        if (!properties.getPrometheus().isEnabled()) {
            return Mono.just(new PrometheusModels.ScrapeTargetsResult(
                    0, 0, 0, List.of(), "Prometheus is disabled"));
        }
        return webClient.get()
                .uri(uriBuilder -> {
                    var b = uriBuilder.path("/api/v1/targets");
                    if (StringUtils.hasText(state)) {
                        b.queryParam("state", "{state}");
                        return b.build(state.trim());
                    }
                    return b.build();
                })
                .retrieve()
                .bodyToMono(String.class)
                .map(this::parseTargets)
                .onErrorResume(ex -> Mono.just(new PrometheusModels.ScrapeTargetsResult(
                        0, 0, 0, List.of(), ClientSupport.formatError(ex))));
    }

    public Mono<PrometheusModels.MetricSearchResult> searchMetrics(String pattern, Integer limit) {
        if (!properties.getPrometheus().isEnabled()) {
            return Mono.just(new PrometheusModels.MetricSearchResult(
                    pattern, 0, 0, false, List.of(), "Prometheus is disabled"));
        }
        int effectiveLimit = limit != null && limit > 0
                ? Math.min(limit, 200)
                : properties.getLimits().getMaxSeries();

        Pattern regex;
        try {
            regex = StringUtils.hasText(pattern)
                    ? Pattern.compile(pattern, Pattern.CASE_INSENSITIVE)
                    : null;
        } catch (Exception e) {
            return Mono.just(new PrometheusModels.MetricSearchResult(
                    pattern, 0, 0, false, List.of(), "Invalid regex pattern: " + e.getMessage()));
        }

        Mono<PrometheusModels.LabelValuesResult> namesMono = fetchLabelValues("__name__", null, Integer.MAX_VALUE);

        Mono<Map<String, PrometheusModels.MetricMetadata>> metadataMono = webClient.get()
                .uri("/api/v1/metadata")
                .retrieve()
                .bodyToMono(String.class)
                .map(this::parseMetadataMap)
                .onErrorReturn(Map.of());

        return Mono.zip(namesMono, metadataMono)
                .map(tuple -> {
                    PrometheusModels.LabelValuesResult labelRes = tuple.getT1();
                    if (labelRes.error() != null) {
                        return new PrometheusModels.MetricSearchResult(
                                pattern, 0, 0, false, List.of(), labelRes.error());
                    }
                    Map<String, PrometheusModels.MetricMetadata> meta = tuple.getT2();
                    List<String> matched = labelRes.values().stream()
                            .filter(name -> regex == null || regex.matcher(name).find())
                            .sorted()
                            .toList();
                    boolean truncated = matched.size() > effectiveLimit;
                    List<PrometheusModels.MetricMetadata> items = matched.stream()
                            .limit(effectiveLimit)
                            .map(name -> meta.getOrDefault(name, new PrometheusModels.MetricMetadata(name, null, null)))
                            .toList();
                    return new PrometheusModels.MetricSearchResult(
                            pattern, matched.size(), items.size(), truncated, items, null);
                })
                .onErrorResume(ex -> Mono.just(new PrometheusModels.MetricSearchResult(
                        pattern, 0, 0, false, List.of(), ClientSupport.formatError(ex))));
    }

    public Mono<PrometheusModels.LabelValuesResult> getLabelValues(String label, String match) {
        return fetchLabelValues(label, match, 500);
    }

    private Mono<PrometheusModels.LabelValuesResult> fetchLabelValues(String label, String match, int cap) {
        if (!properties.getPrometheus().isEnabled()) {
            return Mono.just(new PrometheusModels.LabelValuesResult(
                    label, 0, 0, false, List.of(), "Prometheus is disabled"));
        }
        if (!StringUtils.hasText(label)) {
            return Mono.just(new PrometheusModels.LabelValuesResult(
                    label, 0, 0, false, List.of(), "label must not be empty"));
        }
        return webClient.get()
                .uri(uriBuilder -> {
                    var b = uriBuilder.path("/api/v1/label/{label}/values");
                    if (StringUtils.hasText(match)) {
                        b.queryParam("match[]", "{match}");
                        return b.build(label.trim(), match.trim());
                    }
                    return b.build(label.trim());
                })
                .retrieve()
                .bodyToMono(String.class)
                .map(body -> parseLabelValues(label, body, cap))
                .onErrorResume(ex -> Mono.just(new PrometheusModels.LabelValuesResult(
                        label, 0, 0, false, List.of(), ClientSupport.formatError(ex))));
    }

    public Mono<PrometheusModels.AlertsResult> getAlerts() {
        if (!properties.getPrometheus().isEnabled()) {
            return Mono.just(new PrometheusModels.AlertsResult(
                    0, List.of(), "Prometheus is disabled"));
        }
        return webClient.get()
                .uri("/api/v1/alerts")
                .retrieve()
                .bodyToMono(String.class)
                .map(this::parseAlerts)
                .onErrorResume(ex -> Mono.just(new PrometheusModels.AlertsResult(
                        0, List.of(), ClientSupport.formatError(ex))));
    }

    private PrometheusModels.InstantQueryResult parseInstantQuery(String promql, String body) {
        JsonNode root = objectMapper.readTree(body);
        if (!"success".equals(root.path("status").asString(""))) {
            return new PrometheusModels.InstantQueryResult(
                    promql, null, 0, 0, false, List.of(),
                    root.path("error").asString("Prometheus query failed"));
        }
        JsonNode data = root.path("data");
        String resultType = data.path("resultType").asString("");
        JsonNode result = data.path("result");

        if ("scalar".equals(resultType) && result.isArray() && result.size() >= 2) {
            String rawVal = result.get(1).asString("");
            PrometheusModels.InstantSample sample = new PrometheusModels.InstantSample(
                    Map.of(),
                    ClientSupport.epochSecondsToIso(result.get(0).asDouble()),
                    ClientSupport.parseDoubleOrNull(rawVal),
                    rawVal);
            return new PrometheusModels.InstantQueryResult(promql, resultType, 1, 1, false, List.of(sample), null);
        }

        int maxSeries = properties.getLimits().getMaxSeries();
        int total = result.isArray() ? result.size() : 0;
        List<PrometheusModels.InstantSample> samples = new ArrayList<>();
        if (result.isArray()) {
            for (int i = 0; i < Math.min(total, maxSeries); i++) {
                JsonNode item = result.get(i);
                Map<String, String> labels = ClientSupport.toStringMap(item.path("metric"));
                JsonNode valArr = item.path("value");
                String ts = valArr.isArray() && valArr.size() >= 1
                        ? ClientSupport.epochSecondsToIso(valArr.get(0).asDouble())
                        : null;
                String rawVal = valArr.isArray() && valArr.size() >= 2 ? valArr.get(1).asString("") : null;
                samples.add(new PrometheusModels.InstantSample(
                        labels, ts, ClientSupport.parseDoubleOrNull(rawVal), rawVal));
            }
        }
        return new PrometheusModels.InstantQueryResult(
                promql, resultType, total, samples.size(), total > maxSeries, samples, null);
    }

    private PrometheusModels.RangeQueryResult parseRangeQuery(
            String promql, String start, String end, String step, String body) {
        JsonNode root = objectMapper.readTree(body);
        if (!"success".equals(root.path("status").asString(""))) {
            return new PrometheusModels.RangeQueryResult(
                    promql, start, end, step, 0, 0, false, List.of(),
                    root.path("error").asString("Prometheus range query failed"));
        }
        JsonNode result = root.path("data").path("result");
        int maxSeries = properties.getLimits().getMaxSeries();
        int maxPoints = properties.getLimits().getMaxSamplePointsPerSeries();
        int total = result.isArray() ? result.size() : 0;

        List<PrometheusModels.RangeSeries> seriesList = new ArrayList<>();
        if (result.isArray()) {
            for (int i = 0; i < Math.min(total, maxSeries); i++) {
                JsonNode item = result.get(i);
                Map<String, String> labels = ClientSupport.toStringMap(item.path("metric"));
                JsonNode values = item.path("values");
                seriesList.add(buildRangeSeries(labels, values, maxPoints));
            }
        }
        return new PrometheusModels.RangeQueryResult(
                promql, start, end, step, total, seriesList.size(), total > maxSeries, seriesList, null);
    }

    private PrometheusModels.RangeSeries buildRangeSeries(
            Map<String, String> labels, JsonNode values, int maxPoints) {
        int totalPoints = values.isArray() ? values.size() : 0;
        double min = Double.POSITIVE_INFINITY;
        double max = Double.NEGATIVE_INFINITY;
        double sum = 0.0;
        int numericCount = 0;
        Double latest = null;
        String latestTs = null;

        List<PrometheusModels.DataPoint> allPoints = new ArrayList<>(totalPoints);
        if (values.isArray()) {
            for (JsonNode pair : values) {
                if (pair.isArray() && pair.size() >= 2) {
                    String ts = ClientSupport.epochSecondsToIso(pair.get(0).asDouble());
                    Double v = ClientSupport.parseDoubleOrNull(pair.get(1).asString(""));
                    allPoints.add(new PrometheusModels.DataPoint(ts, v));
                    if (v != null) {
                        min = Math.min(min, v);
                        max = Math.max(max, v);
                        sum += v;
                        numericCount++;
                        latest = v;
                        latestTs = ts;
                    }
                }
            }
        }

        List<PrometheusModels.DataPoint> sampled = downsample(allPoints, maxPoints);
        return new PrometheusModels.RangeSeries(
                labels,
                totalPoints,
                numericCount > 0 ? ClientSupport.round4(min) : null,
                numericCount > 0 ? ClientSupport.round4(max) : null,
                numericCount > 0 ? ClientSupport.round4(sum / numericCount) : null,
                latest != null ? ClientSupport.round4(latest) : null,
                latestTs,
                sampled);
    }

    private List<PrometheusModels.DataPoint> downsample(List<PrometheusModels.DataPoint> points, int maxPoints) {
        if (points.size() <= maxPoints || maxPoints <= 1) {
            return points;
        }
        List<PrometheusModels.DataPoint> sampled = new ArrayList<>(maxPoints);
        double stride = (double) (points.size() - 1) / (maxPoints - 1);
        for (int i = 0; i < maxPoints; i++) {
            int idx = (int) Math.round(i * stride);
            sampled.add(points.get(Math.min(idx, points.size() - 1)));
        }
        return sampled;
    }

    private PrometheusModels.ScrapeTargetsResult parseTargets(String body) {
        JsonNode root = objectMapper.readTree(body);
        if (!"success".equals(root.path("status").asString(""))) {
            return new PrometheusModels.ScrapeTargetsResult(
                    0, 0, 0, List.of(), root.path("error").asString("Failed to fetch targets"));
        }
        JsonNode activeTargets = root.path("data").path("activeTargets");
        List<PrometheusModels.ScrapeTarget> targets = new ArrayList<>();
        int upCount = 0;
        int downCount = 0;

        if (activeTargets.isArray()) {
            for (JsonNode t : activeTargets) {
                Map<String, String> labels = ClientSupport.toStringMap(t.path("labels"));
                String health = t.path("health").asString("unknown");
                if ("up".equalsIgnoreCase(health)) {
                    upCount++;
                } else if ("down".equalsIgnoreCase(health)) {
                    downCount++;
                }
                String lastError = t.path("lastError").asString("");
                targets.add(new PrometheusModels.ScrapeTarget(
                        labels.getOrDefault("job", ""),
                        labels.getOrDefault("instance", ""),
                        health,
                        t.path("scrapeUrl").asString(""),
                        t.path("lastScrape").asString(""),
                        t.path("lastScrapeDuration").isNumber()
                                ? ClientSupport.round4(t.path("lastScrapeDuration").asDouble())
                                : null,
                        lastError.isEmpty() ? null : TimeUtils.truncate(lastError, 200),
                        labels));
            }
        }
        targets.sort(Comparator.comparing(PrometheusModels.ScrapeTarget::job)
                .thenComparing(PrometheusModels.ScrapeTarget::instance));
        return new PrometheusModels.ScrapeTargetsResult(targets.size(), upCount, downCount, targets, null);
    }

    private Map<String, PrometheusModels.MetricMetadata> parseMetadataMap(String body) {
        JsonNode root = objectMapper.readTree(body);
        JsonNode data = root.path("data");
        Map<String, PrometheusModels.MetricMetadata> map = new LinkedHashMap<>();
        if (data.isObject()) {
            for (Map.Entry<String, JsonNode> entry : data.properties()) {
                JsonNode arr = entry.getValue();
                if (arr.isArray() && !arr.isEmpty()) {
                    JsonNode first = arr.get(0);
                    map.put(entry.getKey(), new PrometheusModels.MetricMetadata(
                            entry.getKey(),
                            first.path("type").asString(null),
                            first.path("help").asString(null)));
                }
            }
        }
        return map;
    }

    private PrometheusModels.LabelValuesResult parseLabelValues(String label, String body, int cap) {
        JsonNode root = objectMapper.readTree(body);
        if (!"success".equals(root.path("status").asString(""))) {
            return new PrometheusModels.LabelValuesResult(
                    label, 0, 0, false, List.of(), root.path("error").asString("Failed to fetch label values"));
        }
        JsonNode data = root.path("data");
        List<String> values = new ArrayList<>();
        if (data.isArray()) {
            for (JsonNode n : data) {
                values.add(n.asString(""));
            }
        }
        Collections.sort(values);
        boolean truncated = values.size() > cap;
        List<String> limited = truncated ? values.subList(0, cap) : values;
        return new PrometheusModels.LabelValuesResult(label, values.size(), limited.size(), truncated, limited, null);
    }

    private PrometheusModels.AlertsResult parseAlerts(String body) {
        JsonNode root = objectMapper.readTree(body);
        if (!"success".equals(root.path("status").asString(""))) {
            return new PrometheusModels.AlertsResult(
                    0, List.of(), root.path("error").asString("Failed to fetch alerts"));
        }
        JsonNode alertsNode = root.path("data").path("alerts");
        List<PrometheusModels.AlertItem> items = new ArrayList<>();
        if (alertsNode.isArray()) {
            for (JsonNode a : alertsNode) {
                Map<String, String> labels = ClientSupport.toStringMap(a.path("labels"));
                Map<String, String> annotations = ClientSupport.toStringMap(a.path("annotations"));
                String summary = annotations.getOrDefault("summary",
                        annotations.getOrDefault("description", annotations.getOrDefault("message", "")));
                items.add(new PrometheusModels.AlertItem(
                        "prometheus",
                        labels.getOrDefault("alertname", "unknown"),
                        a.path("state").asString("unknown"),
                        labels.getOrDefault("severity", ""),
                        summary,
                        a.path("activeAt").asString(""),
                        labels));
            }
        }
        return new PrometheusModels.AlertsResult(items.size(), items, null);
    }
}