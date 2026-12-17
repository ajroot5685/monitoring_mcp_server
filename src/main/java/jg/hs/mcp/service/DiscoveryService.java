package jg.hs.mcp.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import jg.hs.mcp.client.GrafanaClient;
import jg.hs.mcp.client.LokiClient;
import jg.hs.mcp.client.PrometheusClient;
import jg.hs.mcp.client.PromtailClient;
import jg.hs.mcp.client.TempoClient;
import jg.hs.mcp.config.MonitoringProperties;
import jg.hs.mcp.model.DiagnosticModels;
import jg.hs.mcp.model.LokiModels;
import jg.hs.mcp.model.PrometheusModels;
import jg.hs.mcp.model.TempoModels;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

@Service
public class DiscoveryService {

    private final PrometheusClient prometheusClient;
    private final LokiClient lokiClient;
    private final TempoClient tempoClient;
    private final GrafanaClient grafanaClient;
    private final PromtailClient promtailClient;
    private final MonitoringProperties properties;

    public DiscoveryService(
            PrometheusClient prometheusClient,
            LokiClient lokiClient,
            TempoClient tempoClient,
            GrafanaClient grafanaClient,
            PromtailClient promtailClient,
            MonitoringProperties properties) {
        this.prometheusClient = prometheusClient;
        this.lokiClient = lokiClient;
        this.tempoClient = tempoClient;
        this.grafanaClient = grafanaClient;
        this.promtailClient = promtailClient;
        this.properties = properties;
    }

    public Mono<DiagnosticModels.StackHealthResult> getStackHealth() {
        return Mono.zip(
                        prometheusClient.checkHealth(),
                        lokiClient.checkHealth(),
                        tempoClient.checkHealth(),
                        grafanaClient.checkHealth(),
                        promtailClient.checkHealth())
                .map(tuple -> {
                    List<DiagnosticModels.ComponentHealth> list = List.of(
                            tuple.getT1(), tuple.getT2(), tuple.getT3(), tuple.getT4(), tuple.getT5());
                    boolean allHealthy = list.stream()
                            .filter(DiagnosticModels.ComponentHealth::enabled)
                            .allMatch(DiagnosticModels.ComponentHealth::healthy);
                    return new DiagnosticModels.StackHealthResult(allHealthy, list);
                });
    }

    public Mono<DiagnosticModels.ObservabilityInventory> discoverInventory() {
        Mono<PrometheusModels.LabelValuesResult> promJobs = prometheusClient.getLabelValues("job", null);
        Mono<PrometheusModels.LabelValuesResult> promInstances = prometheusClient.getLabelValues("instance", null);
        Mono<LokiModels.LabelValuesResult> lokiLabels = lokiClient.getLabels(null, null);
        Mono<LokiModels.LabelValuesResult> lokiJobs = lokiClient.getLabelValues("job", null, null);
        Mono<TempoModels.TagValuesResult> tempoServices = tempoClient.getTagValues("service.name")
                .flatMap(res -> (res.values().isEmpty() && (res.error() == null || res.error().startsWith("HTTP 4")))
                        ? tempoClient.getTagValues("resource.service.name")
                        : Mono.just(res));

        return Mono.zip(promJobs, promInstances, lokiLabels, lokiJobs, tempoServices)
                .map(t -> {
                    List<String> warnings = new ArrayList<>();
                    if (t.getT1().error() != null) {
                        warnings.add("Prometheus jobs: " + t.getT1().error());
                    }
                    if (t.getT2().error() != null) {
                        warnings.add("Prometheus instances: " + t.getT2().error());
                    }
                    if (t.getT3().error() != null) {
                        warnings.add("Loki labels: " + t.getT3().error());
                    }
                    if (t.getT4().error() != null) {
                        warnings.add("Loki jobs: " + t.getT4().error());
                    }
                    if (t.getT5().error() != null) {
                        warnings.add("Tempo services: " + t.getT5().error());
                    }
                    return new DiagnosticModels.ObservabilityInventory(
                            t.getT1().values(),
                            t.getT2().values(),
                            t.getT3().values(),
                            t.getT4().values(),
                            t.getT5().values(),
                            warnings);
                });
    }

    public Mono<PrometheusModels.AlertsResult> getActiveAlerts() {
        return Mono.zip(prometheusClient.getAlerts(), grafanaClient.getAlerts())
                .map(tuple -> {
                    List<PrometheusModels.AlertItem> combined = new ArrayList<>();
                    combined.addAll(tuple.getT1().alerts());
                    combined.addAll(tuple.getT2().alerts());

                    List<String> errors = new ArrayList<>();
                    if (tuple.getT1().error() != null) {
                        errors.add("Prometheus: " + tuple.getT1().error());
                    }
                    if (tuple.getT2().error() != null) {
                        errors.add("Grafana: " + tuple.getT2().error());
                    }
                    String errorSummary = errors.isEmpty() ? null : String.join(" | ", errors);
                    return new PrometheusModels.AlertsResult(combined.size(), combined, errorSummary);
                });
    }

    public Mono<DiagnosticModels.PromtailStatusResult> getPromtailStatus() {
        Mono<DiagnosticModels.ComponentHealth> healthMono = promtailClient.checkHealth();
        Mono<String> targetsMono = promtailClient.getTargetsSummary();
        Mono<PrometheusModels.InstantQueryResult> activeFilesMono = prometheusClient.query(
                "sum(promtail_files_active_total)", null);
        Mono<PrometheusModels.InstantQueryResult> readBytesRateMono = prometheusClient.query(
                "sum(rate(promtail_read_bytes_total[5m]))", null);
        Mono<PrometheusModels.InstantQueryResult> sentEntriesRateMono = prometheusClient.query(
                "sum(rate(promtail_sent_entries_total[5m]))", null);
        Mono<PrometheusModels.InstantQueryResult> droppedEntriesRateMono = prometheusClient.query(
                "sum(rate(promtail_dropped_entries_total[5m]))", null);

        return Mono.zip(
                        healthMono, targetsMono, activeFilesMono, readBytesRateMono, sentEntriesRateMono,
                        droppedEntriesRateMono)
                .map(t -> {
                    List<String> warnings = new ArrayList<>();
                    if (!t.getT1().healthy()) {
                        warnings.add("Promtail health check failed: " + t.getT1().detail());
                    }
                    Map<String, Double> metrics = new LinkedHashMap<>();
                    List<PrometheusModels.InstantQueryResult> metricResults = List.of(
                            t.getT3(), t.getT4(), t.getT5(), t.getT6());
                    boolean hadPrometheusError = false;
                    for (PrometheusModels.InstantQueryResult res : metricResults) {
                        if (res != null && res.error() != null) {
                            hadPrometheusError = true;
                            String msg = "Prometheus promtail metrics: " + res.error();
                            if (!warnings.contains(msg)) {
                                warnings.add(msg);
                            }
                        }
                    }
                    putScalar(metrics, "activeFiles", t.getT3());
                    putScalar(metrics, "readBytesPerSec_5m", t.getT4());
                    putScalar(metrics, "sentEntriesPerSec_5m", t.getT5());
                    putScalar(metrics, "droppedEntriesPerSec_5m", t.getT6());
                    if (metrics.isEmpty() && !hadPrometheusError) {
                        warnings.add(
                                "No promtail_* metrics found in Prometheus (Promtail may not be scraped by Prometheus)");
                    }
                    return new DiagnosticModels.PromtailStatusResult(
                            t.getT1().healthy(),
                            properties.getPromtail().getUrl(),
                            t.getT1().detail(),
                            metrics,
                            t.getT2(),
                            warnings);
                });
    }

    private void putScalar(Map<String, Double> target, String key, PrometheusModels.InstantQueryResult result) {
        if (result != null && result.error() == null && !result.samples().isEmpty()) {
            Double val = result.samples().get(0).value();
            if (val != null) {
                target.put(key, Math.round(val * 10000.0) / 10000.0);
            }
        }
    }
}