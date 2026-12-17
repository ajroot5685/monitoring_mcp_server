package jg.hs.mcp.client;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Map.Entry;
import jg.hs.mcp.config.MonitoringProperties;
import jg.hs.mcp.model.DiagnosticModels;
import jg.hs.mcp.model.DiagnosticModels.ComponentHealth;
import jg.hs.mcp.util.TimeUtils;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;

final class ClientSupport {

    private ClientSupport() {
    }

    static Mono<DiagnosticModels.ComponentHealth> checkHealth(
            WebClient webClient,
            MonitoringProperties.EndpointConfig config,
            String component,
            String healthPath
    ) {
        if (!config.isEnabled()) {
            return Mono.just(
                    new ComponentHealth(component, config.getUrl(), false, false, 0, "Disabled by configuration"));
        }
        long startNanos = System.nanoTime();
        return webClient.get()
                .uri(healthPath)
                .retrieve()
                .toEntity(String.class)
                .map(resp -> {
                    long latencyMs = (System.nanoTime() - startNanos) / 1_000_000L;
                    String body = resp.getBody() != null ? TimeUtils.truncate(resp.getBody().trim(), 120) : "OK";
                    return new DiagnosticModels.ComponentHealth(
                            component,
                            config.getUrl(),
                            true,
                            resp.getStatusCode().is2xxSuccessful(),
                            latencyMs,
                            "HTTP " + resp.getStatusCode().value() + (body.isEmpty() ? "" : ": " + body)
                    );
                })
                .onErrorResume(ex -> {
                    long latencyMs = (System.nanoTime() - startNanos) / 1_000_000L;
                    return Mono.just(
                            new DiagnosticModels.ComponentHealth(component, config.getUrl(), true, false, latencyMs,
                                    formatError(ex)
                            ));
                });
    }

    static Map<String, String> toStringMap(JsonNode node) {
        Map<String, String> map = new LinkedHashMap<>();
        if (node != null && node.isObject()) {
            for (Entry<String, JsonNode> entry : node.properties()) {
                map.put(entry.getKey(), entry.getValue().asString(""));
            }
        }
        return map;
    }

    static Double parseDoubleOrNull(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            double value = Double.parseDouble(raw);
            return (Double.isNaN(value) || Double.isInfinite(value)) ? null : value;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    static String epochSecondsToIso(double epochSeconds) {
        long secs = (long) epochSeconds;
        long nanos = (long) ((epochSeconds - secs) * 1_000_000_000L);
        return Instant.ofEpochSecond(secs, nanos).toString();
    }

    static String epochNanosToIso(String nanosStr) {
        try {
            long nanos = Long.parseLong(nanosStr);
            return Instant.ofEpochSecond(nanos / 1_000_000_000L, nanos % 1_000_000_000L).toString();
        } catch (NumberFormatException e) {
            return nanosStr;
        }
    }

    static double round4(double value) {
        return Math.round(value * 10000.0) / 10000.0;
    }

    static String formatError(Throwable ex) {
        if (ex instanceof WebClientResponseException wcre) {
            String body = TimeUtils.truncate(wcre.getResponseBodyAsString().replaceAll("\\s+", " ").trim(), 240);
            return "HTTP " + wcre.getStatusCode().value() + (body.isEmpty() ? "" : ": " + body);
        }
        Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
        String msg = cause.getMessage();
        return cause.getClass().getSimpleName() + (msg != null ? ": " + TimeUtils.truncate(msg, 240) : "");
    }
}
