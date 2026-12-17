package jg.hs.mcp.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import jg.hs.mcp.client.LokiClient;
import jg.hs.mcp.client.PrometheusClient;
import jg.hs.mcp.client.TempoClient;
import jg.hs.mcp.model.DiagnosticModels;
import jg.hs.mcp.model.PrometheusModels;
import jg.hs.mcp.model.TempoModels;
import jg.hs.mcp.util.TimeUtils;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Mono;

@Service
public class ApplicationStatusService {

    private static final List<String> PREFERRED_LOKI_SERVICE_LABELS = List.of(
            "service_name", "service", "app", "application", "container", "container_name", "job");

    private final PrometheusClient prometheusClient;
    private final LokiClient lokiClient;
    private final TempoClient tempoClient;

    public ApplicationStatusService(
            PrometheusClient prometheusClient,
            LokiClient lokiClient,
            TempoClient tempoClient) {
        this.prometheusClient = prometheusClient;
        this.lokiClient = lokiClient;
        this.tempoClient = tempoClient;
    }

    public Mono<DiagnosticModels.ApplicationStatusResult> getApplicationStatus(String service, String window) {
        if (!StringUtils.hasText(service)) {
            return Mono.just(new DiagnosticModels.ApplicationStatusResult(
                    service, window, List.of(), Map.of(), null, null, List.of("service must not be empty")));
        }
        String svc = service.trim();
        String w;
        try {
            w = TimeUtils.sanitizePromQlWindow(window, "15m");
        } catch (IllegalArgumentException e) {
            return Mono.just(new DiagnosticModels.ApplicationStatusResult(
                    svc, window, List.of(), Map.of(), null, null, List.of(e.getMessage())));
        }

        String escapedLiteral = TimeUtils.escapePromQlLabelValue(svc);
        String escapedRegex = TimeUtils.escapePromQlRegexLiteral(svc);
        String rateWindow = "5m";

        Mono<PrometheusModels.ScrapeTargetsResult> targetsMono = prometheusClient.getTargets("active");
        Mono<MetricsBundle> metricsMono = collectAppMetrics(escapedRegex, rateWindow);
        Mono<DiagnosticModels.LogSnapshot> logsMono = collectAppLogs(escapedLiteral, escapedRegex, w);
        Mono<DiagnosticModels.TraceSnapshot> tracesMono = collectAppTraces(svc, w);

        return Mono.zip(targetsMono, metricsMono, logsMono, tracesMono)
                .map(t -> {
                    List<String> warnings = new ArrayList<>();
                    List<PrometheusModels.ScrapeTarget> matchedTargets = List.of();
                    if (t.getT1().error() != null) {
                        warnings.add("Prometheus targets: " + t.getT1().error());
                    } else {
                        String lower = svc.toLowerCase(Locale.ROOT);
                        matchedTargets = t.getT1().targets().stream()
                                .filter(target -> matchesTarget(target, lower))
                                .toList();
                    }
                    warnings.addAll(t.getT2().warnings());
                    if (t.getT3().error() != null) {
                        warnings.add("Loki: " + t.getT3().error());
                    }
                    if (t.getT4().error() != null) {
                        warnings.add("Tempo: " + t.getT4().error());
                    }
                    return new DiagnosticModels.ApplicationStatusResult(
                            svc, w, matchedTargets, t.getT2().metrics(), t.getT3(), t.getT4(), warnings);
                });
    }

    private Mono<MetricsBundle> collectAppMetrics(String escapedRegexService, String rateWindow) {
        String jobRegex = "(?i).*" + escapedRegexService + ".*";

        Mono<PrometheusModels.InstantQueryResult> upMono = prometheusClient.query(
                "up{job=~\"" + jobRegex + "\"}", null);
        Mono<PrometheusModels.InstantQueryResult> httpRpsMono = prometheusClient.query(
                "sum(rate(http_server_requests_seconds_count{job=~\"" + jobRegex + "\"}[" + rateWindow + "]))"
                        + " or sum(rate(http_requests_total{job=~\"" + jobRegex + "\"}[" + rateWindow + "]))",
                null);
        Mono<PrometheusModels.InstantQueryResult> http5xxMono = prometheusClient.query(
                "sum(rate(http_server_requests_seconds_count{job=~\"" + jobRegex + "\",status=~\"5..\"}[" + rateWindow
                        + "]))"
                        + " or sum(rate(http_requests_total{job=~\"" + jobRegex + "\",status=~\"5..\"}[" + rateWindow
                        + "]))",
                null);
        Mono<PrometheusModels.InstantQueryResult> httpP95Mono = prometheusClient.query(
                "histogram_quantile(0.95, sum by (le) (rate(http_server_requests_seconds_bucket{job=~\"" + jobRegex
                        + "\"}[" + rateWindow + "])))"
                        + " or histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket{job=~\""
                        + jobRegex + "\"}[" + rateWindow + "])))",
                null);
        Mono<PrometheusModels.InstantQueryResult> cpuMono = prometheusClient.query(
                "sum(rate(process_cpu_seconds_total{job=~\"" + jobRegex + "\"}[" + rateWindow + "]))"
                        + " or avg(process_cpu_usage{job=~\"" + jobRegex + "\"})",
                null);
        Mono<PrometheusModels.InstantQueryResult> memMono = prometheusClient.query(
                "sum(process_resident_memory_bytes{job=~\"" + jobRegex + "\"})"
                        + " or sum(jvm_memory_used_bytes{job=~\"" + jobRegex + "\",area=\"heap\"})",
                null);

        return Mono.zip(upMono, httpRpsMono, http5xxMono, httpP95Mono, cpuMono, memMono)
                .map(t -> {
                    List<String> metricWarnings = new ArrayList<>();
                    for (PrometheusModels.InstantQueryResult res : List.of(
                            t.getT1(), t.getT2(), t.getT3(), t.getT4(), t.getT5(), t.getT6())) {
                        if (res.error() != null) {
                            String msg = "Prometheus metrics: " + res.error();
                            if (!metricWarnings.contains(msg)) {
                                metricWarnings.add(msg);
                            }
                        }
                    }
                    Map<String, Object> metrics = new LinkedHashMap<>();
                    if (t.getT1().error() == null && !t.getT1().samples().isEmpty()) {
                        long upInstances = t.getT1().samples().stream()
                                .filter(s -> s.value() != null && s.value() >= 1.0)
                                .count();
                        metrics.put("upInstances", upInstances);
                        metrics.put("totalInstances", t.getT1().samples().size());
                    }
                    Double rps = firstValue(t.getT2());
                    Double errRps = firstValue(t.getT3());
                    if (rps != null) {
                        metrics.put("httpRequestsPerSec", round3(rps));
                    }
                    if (errRps != null) {
                        metrics.put("http5xxPerSec", round3(errRps));
                        if (rps != null && rps > 0) {
                            metrics.put("http5xxErrorRatePercent", round3((errRps / rps) * 100.0));
                        }
                    }
                    Double p95Sec = firstValue(t.getT4());
                    if (p95Sec != null) {
                        metrics.put("httpLatencyP95Ms", round3(p95Sec * 1000.0));
                    }
                    Double cpu = firstValue(t.getT5());
                    if (cpu != null) {
                        metrics.put("processCpuCoresOrRatio", round3(cpu));
                    }
                    Double memBytes = firstValue(t.getT6());
                    if (memBytes != null) {
                        metrics.put("memoryUsedMb", round3(memBytes / (1024.0 * 1024.0)));
                    }
                    return new MetricsBundle(metrics, metricWarnings);
                });
    }

    private Mono<DiagnosticModels.LogSnapshot> collectAppLogs(
            String escapedLiteralService, String escapedRegexService, String window) {
        return lokiClient.getLabels("now-" + window, "now")
                .flatMap(labelsRes -> {
                    if (labelsRes.error() != null) {
                        return Mono.just(new DiagnosticModels.LogSnapshot(
                                null, 0, List.of(), labelsRes.error()));
                    }
                    String chosenLabel = PREFERRED_LOKI_SERVICE_LABELS.stream()
                            .filter(l -> labelsRes.values().contains(l))
                            .findFirst()
                            .orElse(labelsRes.values().isEmpty() ? "job" : labelsRes.values().get(0));

                    String errorQuery = "{" + chosenLabel + "=~\"(?i).*" + escapedRegexService + ".*\"}"
                            + " |~ \"(?i)(error|exception|fatal|panic)\"";

                    return lokiClient.queryRange(errorQuery, "now-" + window, "now", 15, "backward")
                            .flatMap(res -> {
                                if (res.error() != null) {
                                    return Mono.just(new DiagnosticModels.LogSnapshot(
                                            errorQuery, 0, List.of(), res.error()));
                                }
                                if (!res.entries().isEmpty()) {
                                    return Mono.just(new DiagnosticModels.LogSnapshot(
                                            errorQuery, res.entries().size(), res.entries(), null));
                                }
                                String fallbackLabel = labelsRes.values().contains("job") ? "job" : chosenLabel;
                                String fallbackQuery =
                                        "{" + fallbackLabel + "=~\".+\"} |= \"" + escapedLiteralService + "\""
                                                + " |~ \"(?i)(error|exception|fatal|panic)\"";
                                return lokiClient.queryRange(fallbackQuery, "now-" + window, "now", 15, "backward")
                                        .map(fb -> new DiagnosticModels.LogSnapshot(
                                                fb.entries().isEmpty() ? errorQuery : fallbackQuery,
                                                fb.entries().size(),
                                                fb.entries(),
                                                fb.error()));
                            });
                });
    }

    private Mono<DiagnosticModels.TraceSnapshot> collectAppTraces(String service, String window) {
        Mono<TempoModels.TraceSearchResult> recentMono = tempoClient.searchTraces(
                null, service, null, null, null, "now-" + window, "now", 10);
        Mono<TempoModels.TraceSearchResult> errorMono = tempoClient.searchTraces(
                null, service, null, null, "error", "now-" + window, "now", 10);

        return Mono.zip(recentMono, errorMono)
                .map(t -> {
                    String err = t.getT1().error() != null ? t.getT1().error() : t.getT2().error();
                    return new DiagnosticModels.TraceSnapshot(
                            t.getT1().totalFound(),
                            t.getT2().totalFound(),
                            t.getT1().traces(),
                            t.getT2().traces(),
                            err);
                });
    }

    private boolean matchesTarget(PrometheusModels.ScrapeTarget target, String lowerService) {
        if (target.job().toLowerCase(Locale.ROOT).contains(lowerService)
                || target.instance().toLowerCase(Locale.ROOT).contains(lowerService)) {
            return true;
        }
        for (String key : List.of("service", "service_name", "app", "application", "container")) {
            String v = target.labels().get(key);
            if (v != null && v.toLowerCase(Locale.ROOT).contains(lowerService)) {
                return true;
            }
        }
        return false;
    }

    private Double firstValue(PrometheusModels.InstantQueryResult result) {
        if (result == null || result.error() != null || result.samples().isEmpty()) {
            return null;
        }
        return result.samples().get(0).value();
    }

    private double round3(double v) {
        return Math.round(v * 1000.0) / 1000.0;
    }

    private record MetricsBundle(Map<String, Object> metrics, List<String> warnings) {
    }
}