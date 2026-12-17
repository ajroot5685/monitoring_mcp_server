package jg.hs.mcp.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import jg.hs.mcp.client.PrometheusClient;
import jg.hs.mcp.model.DiagnosticModels;
import jg.hs.mcp.model.PrometheusModels;
import jg.hs.mcp.util.TimeUtils;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Mono;

@Service
public class NginxMonitoringService {

    private final PrometheusClient prometheusClient;

    public NginxMonitoringService(PrometheusClient prometheusClient) {
        this.prometheusClient = prometheusClient;
    }

    public Mono<DiagnosticModels.NginxOverviewResult> getNginxOverview(String instance, String window) {
        String w;
        try {
            w = TimeUtils.sanitizePromQlWindow(window, "5m");
        } catch (IllegalArgumentException e) {
            return Mono.just(new DiagnosticModels.NginxOverviewResult(window, List.of(), List.of(e.getMessage())));
        }

        String selector = StringUtils.hasText(instance)
                ? "{instance=~\".*" + TimeUtils.escapePromQlRegexLiteral(instance.trim()) + ".*\"}"
                : "";

        Mono<PrometheusModels.InstantQueryResult> upMono = prometheusClient.query(
                "nginx_up" + selector, null);
        Mono<PrometheusModels.InstantQueryResult> activeMono = prometheusClient.query(
                "nginx_connections_active" + selector, null);
        Mono<PrometheusModels.InstantQueryResult> readingMono = prometheusClient.query(
                "nginx_connections_reading" + selector, null);
        Mono<PrometheusModels.InstantQueryResult> writingMono = prometheusClient.query(
                "nginx_connections_writing" + selector, null);
        Mono<PrometheusModels.InstantQueryResult> waitingMono = prometheusClient.query(
                "nginx_connections_waiting" + selector, null);
        Mono<PrometheusModels.InstantQueryResult> rpsMono = prometheusClient.query(
                "rate(nginx_http_requests_total" + selector + "[" + w + "])", null);
        Mono<PrometheusModels.InstantQueryResult> acceptedMono = prometheusClient.query(
                "rate(nginx_connections_accepted" + selector + "[" + w + "])", null);
        Mono<PrometheusModels.InstantQueryResult> handledMono = prometheusClient.query(
                "rate(nginx_connections_handled" + selector + "[" + w + "])", null);

        return Mono.zip(
                List.of(upMono, activeMono, readingMono, writingMono, waitingMono, rpsMono, acceptedMono, handledMono),
                results -> buildResult(w, results));
    }

    private DiagnosticModels.NginxOverviewResult buildResult(String window, Object[] raw) {
        PrometheusModels.InstantQueryResult up = (PrometheusModels.InstantQueryResult) raw[0];
        PrometheusModels.InstantQueryResult active = (PrometheusModels.InstantQueryResult) raw[1];
        PrometheusModels.InstantQueryResult reading = (PrometheusModels.InstantQueryResult) raw[2];
        PrometheusModels.InstantQueryResult writing = (PrometheusModels.InstantQueryResult) raw[3];
        PrometheusModels.InstantQueryResult waiting = (PrometheusModels.InstantQueryResult) raw[4];
        PrometheusModels.InstantQueryResult rps = (PrometheusModels.InstantQueryResult) raw[5];
        PrometheusModels.InstantQueryResult accepted = (PrometheusModels.InstantQueryResult) raw[6];
        PrometheusModels.InstantQueryResult handled = (PrometheusModels.InstantQueryResult) raw[7];

        List<String> warnings = new ArrayList<>();
        for (Object item : raw) {
            PrometheusModels.InstantQueryResult res = (PrometheusModels.InstantQueryResult) item;
            if (res != null && res.error() != null && !warnings.contains(res.error())) {
                warnings.add(res.error());
            }
        }

        Map<String, Double> upMap = byInstance(up);
        Map<String, Double> activeMap = byInstance(active);
        Map<String, Double> readingMap = byInstance(reading);
        Map<String, Double> writingMap = byInstance(writing);
        Map<String, Double> waitingMap = byInstance(waiting);
        Map<String, Double> rpsMap = byInstance(rps);
        Map<String, Double> acceptedMap = byInstance(accepted);
        Map<String, Double> handledMap = byInstance(handled);

        Set<String> instances = new TreeSet<>();
        instances.addAll(upMap.keySet());
        instances.addAll(activeMap.keySet());
        instances.addAll(rpsMap.keySet());

        List<DiagnosticModels.NginxSnapshot> snapshots = new ArrayList<>();
        for (String inst : instances) {
            Double upVal = upMap.get(inst);
            Double acc = acceptedMap.get(inst);
            Double hnd = handledMap.get(inst);
            Double dropped = (acc != null && hnd != null) ? round3(Math.max(0.0, acc - hnd)) : null;

            snapshots.add(new DiagnosticModels.NginxSnapshot(
                    inst,
                    upVal != null ? upVal >= 1.0 : null,
                    roundOrNull(activeMap.get(inst)),
                    roundOrNull(readingMap.get(inst)),
                    roundOrNull(writingMap.get(inst)),
                    roundOrNull(waitingMap.get(inst)),
                    roundOrNull(rpsMap.get(inst)),
                    roundOrNull(acc),
                    roundOrNull(hnd),
                    dropped));
        }

        if (snapshots.isEmpty() && warnings.isEmpty()) {
            warnings.add(
                    "No nginx-exporter metrics (nginx_up / nginx_connections_*) found in Prometheus. Check list_scrape_targets.");
        }
        return new DiagnosticModels.NginxOverviewResult(window, snapshots, warnings);
    }

    private Map<String, Double> byInstance(PrometheusModels.InstantQueryResult result) {
        Map<String, Double> map = new LinkedHashMap<>();
        if (result != null && result.error() == null) {
            for (PrometheusModels.InstantSample sample : result.samples()) {
                String inst = sample.labels().getOrDefault("instance", "unknown");
                if (sample.value() != null) {
                    map.put(inst, sample.value());
                }
            }
        }
        return map;
    }

    private Double roundOrNull(Double v) {
        return v == null ? null : round3(v);
    }

    private double round3(double v) {
        return Math.round(v * 1000.0) / 1000.0;
    }
}
