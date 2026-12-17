package jg.hs.mcp.service;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import jg.hs.mcp.client.LokiClient;
import jg.hs.mcp.client.TempoClient;
import jg.hs.mcp.model.DiagnosticModels;
import jg.hs.mcp.model.LokiModels;
import jg.hs.mcp.util.TimeUtils;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Mono;

@Service
public class TraceCorrelationService {

    private final TempoClient tempoClient;
    private final LokiClient lokiClient;

    public TraceCorrelationService(TempoClient tempoClient, LokiClient lokiClient) {
        this.tempoClient = tempoClient;
        this.lokiClient = lokiClient;
    }

    public Mono<DiagnosticModels.TraceInvestigationResult> investigateTrace(String traceId, String logLookback) {
        if (!StringUtils.hasText(traceId)) {
            return Mono.just(new DiagnosticModels.TraceInvestigationResult(
                    traceId, null, null, List.of("traceId must not be empty")));
        }
        String cleanId = traceId.trim();
        Instant fallbackStart;
        try {
            fallbackStart = TimeUtils.parseTime(logLookback, Instant.now().minus(Duration.ofHours(6)));
        } catch (IllegalArgumentException e) {
            return Mono.just(new DiagnosticModels.TraceInvestigationResult(
                    cleanId, null, null, List.of(e.getMessage())));
        }

        return tempoClient.getTrace(cleanId)
                .flatMap(trace -> {
                    String startStr = fallbackStart.toString();
                    String endStr = Instant.now().toString();
                    if (trace.error() == null && !trace.spans().isEmpty()) {
                        String firstStart = trace.spans().get(0).startTime();
                        if (StringUtils.hasText(firstStart)) {
                            try {
                                Instant center = Instant.parse(firstStart);
                                startStr = center.minus(Duration.ofMinutes(5)).toString();
                                endStr = center.plus(Duration.ofMinutes(5)).toString();
                            } catch (Exception ignored) {
                            }
                        }
                    }

                    String logStart = startStr;
                    String logEnd = endStr;
                    return findCorrelatedLogs(cleanId, logStart, logEnd)
                            .map(logs -> {
                                List<String> warnings = new ArrayList<>();
                                if (trace.error() != null) {
                                    warnings.add("Tempo: " + trace.error());
                                }
                                if (logs.error() != null) {
                                    warnings.add("Loki: " + logs.error());
                                }
                                return new DiagnosticModels.TraceInvestigationResult(cleanId, trace, logs, warnings);
                            });
                });
    }

    private Mono<LokiModels.LogQueryResult> findCorrelatedLogs(String traceId, String start, String end) {
        String escaped = TimeUtils.escapePromQlLabelValue(traceId);
        return lokiClient.getLabels(start, end)
                .flatMap(labels -> {
                    if (labels.error() != null) {
                        return Mono.just(new LokiModels.LogQueryResult(
                                null, null, start, end, 0, false, List.of(), List.of(), labels.error()));
                    }
                    String selectorLabel = labels.values().contains("job")
                            ? "job"
                            : (labels.values().isEmpty() ? "job" : labels.values().get(0));
                    String logql = "{" + selectorLabel + "=~\".+\"} |= \"" + escaped + "\"";
                    return lokiClient.queryRange(logql, start, end, 50, "forward");
                });
    }
}