package jg.hs.mcp.prompt;

import io.modelcontextprotocol.spec.McpSchema;
import java.util.List;
import org.springframework.ai.mcp.annotation.McpArg;
import org.springframework.ai.mcp.annotation.McpPrompt;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Mono;

@Component
public class ObservabilityPrompts {

    @McpPrompt(
            name = "diagnose-host",
            description = "Structured workflow to diagnose host CPU, memory, disk, network, and Nginx bottlenecks.")
    public Mono<McpSchema.GetPromptResult> diagnoseHost(
            @McpArg(name = "instance", description = "Optional host/node-exporter instance filter", required = false)
            String instance,
            @McpArg(name = "window", description = "Lookback window, e.g. '15m' or '1h' (default: '15m')", required = false)
            String window) {
        String w = StringUtils.hasText(window) ? window.trim() : "15m";
        String target =
                StringUtils.hasText(instance) ? "host instance '" + instance.trim() + "'" : "all monitored hosts";
        String text = """
                Perform a comprehensive health check of %s over the last %s:
                1. Call `get_host_overview` (window='%s') to inspect CPU, load averages, memory, filesystems, disk I/O, and network traffic.
                2. Call `get_nginx_overview` (window='%s') to verify host Nginx status, connection states, RPS, and dropped connections.
                3. Call `get_active_alerts` to check for firing alerts.
                4. If any resource exceeds safe thresholds (CPU > 80%%, Memory > 85%%, Disk > 85%%, Disk I/O > 80%%, or Nginx dropped connections > 0), run targeted `prometheus_query_range` and `loki_query_logs` queries to pinpoint the root cause.
                5. Summarize findings clearly with concrete metric values and actionable recommendations.
                """.formatted(target, w, w, w);

        return Mono.just(buildPrompt("Host system & Nginx diagnostic workflow", text));
    }

    @McpPrompt(
            name = "diagnose-application",
            description = "Structured Metrics -> Logs -> Traces RCA workflow for a specific application/service.")
    public Mono<McpSchema.GetPromptResult> diagnoseApplication(
            @McpArg(name = "service", description = "Target application or service name", required = true)
            String service,
            @McpArg(name = "window", description = "Lookback window, e.g. '15m', '1h' (default: '15m')", required = false)
            String window) {
        String w = StringUtils.hasText(window) ? window.trim() : "15m";
        String text = """
                Investigate the health and performance of application '%s' over the last %s:
                1. Call `get_application_status` with service='%s' and window='%s' for a cross-signal snapshot.
                2. If targets are missing or metrics are sparse, call `discover_observability_inventory` and `grafana_search_dashboards` to find exact job/label names and existing panel queries (`grafana_get_dashboard_queries`).
                3. Inspect error logs with `loki_query_logs` and check for recent deployments via `grafana_get_annotations`.
                4. If slow or errored traces exist in Tempo, pick representative traceIds and call `investigate_trace` to inspect the span waterfall and correlated logs.
                5. Report: current status, symptom timeline, root cause evidence (metrics, logs, traces), and recommended next actions.
                """.formatted(service, w, service, w);

        return Mono.just(buildPrompt("Application cross-signal RCA workflow", text));
    }

    @McpPrompt(
            name = "triage-incident",
            description = "End-to-end incident triage across the full Prometheus, Loki, Tempo, Nginx, Host, and Grafana stack.")
    public Mono<McpSchema.GetPromptResult> triageIncident(
            @McpArg(name = "symptom", description = "Brief description of the observed issue or symptom", required = true)
            String symptom,
            @McpArg(name = "window", description = "Lookback window, e.g. '30m', '2h' (default: '30m')", required = false)
            String window) {
        String w = StringUtils.hasText(window) ? window.trim() : "30m";
        String text = """
                Triage the following incident symptom over the last %s: "%s"
                1. Verify observability pipeline health first (`get_monitoring_stack_health` and `list_scrape_targets`). If logs are missing, check `get_promtail_status`.
                2. Check `get_active_alerts` and `grafana_get_annotations` for firing alerts or recent changes.
                3. Check infrastructure baselines: `get_host_overview` and `get_nginx_overview`.
                4. Narrow down impacted applications via `discover_observability_inventory`, `get_application_status`, `loki_query_logs`, and `tempo_search_traces`.
                5. Correlate a failing trace via `investigate_trace` and summarize root cause vs. secondary symptoms with evidence.
                """.formatted(w, symptom);

        return Mono.just(buildPrompt("Full-stack observability incident triage workflow", text));
    }

    private McpSchema.GetPromptResult buildPrompt(String description, String text) {
        McpSchema.TextContent content = McpSchema.TextContent.builder(text).build();
        McpSchema.PromptMessage message = McpSchema.PromptMessage.builder(McpSchema.Role.USER, content).build();
        return McpSchema.GetPromptResult.builder(List.of(message))
                .description(description)
                .build();
    }
}