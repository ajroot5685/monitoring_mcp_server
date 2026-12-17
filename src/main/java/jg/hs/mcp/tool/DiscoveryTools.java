package jg.hs.mcp.tool;

import jg.hs.mcp.client.PrometheusClient;
import jg.hs.mcp.model.DiagnosticModels;
import jg.hs.mcp.model.PrometheusModels;
import jg.hs.mcp.service.DiscoveryService;
import org.springframework.ai.mcp.annotation.McpTool;
import org.springframework.ai.mcp.annotation.McpToolParam;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class DiscoveryTools {

    private final DiscoveryService discoveryService;
    private final PrometheusClient prometheusClient;

    public DiscoveryTools(DiscoveryService discoveryService, PrometheusClient prometheusClient) {
        this.discoveryService = discoveryService;
        this.prometheusClient = prometheusClient;
    }

    @McpTool(
            name = "get_monitoring_stack_health",
            description = "Check connectivity and readiness of all monitoring components (Prometheus, Loki, Tempo, Grafana, Promtail) in parallel.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<DiagnosticModels.StackHealthResult> getMonitoringStackHealth() {
        return discoveryService.getStackHealth();
    }

    @McpTool(
            name = "list_scrape_targets",
            description = "List Prometheus scrape targets with job, instance, up/down health, scrapeUrl, and lastError. Useful to discover monitored applications, node-exporter, nginx-exporter, and promtail.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<PrometheusModels.ScrapeTargetsResult> listScrapeTargets(
            @McpToolParam(description = "Optional target state filter: 'active', 'dropped', or 'any' (default: active)", required = false)
            String state) {
        return prometheusClient.getTargets(state != null && !state.isBlank() ? state : "active");
    }

    @McpTool(
            name = "discover_observability_inventory",
            description = "Discover available Prometheus jobs/instances, Loki labels/jobs, and Tempo service names in one call. Call this first when you are unsure of exact service or label names.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<DiagnosticModels.ObservabilityInventory> discoverObservabilityInventory() {
        return discoveryService.discoverInventory();
    }

    @McpTool(
            name = "get_active_alerts",
            description = "List currently active/firing/pending alerts from both Prometheus and Grafana Alerting.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<PrometheusModels.AlertsResult> getActiveAlerts() {
        return discoveryService.getActiveAlerts();
    }
}