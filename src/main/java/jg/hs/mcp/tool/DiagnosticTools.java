package jg.hs.mcp.tool;

import jg.hs.mcp.model.DiagnosticModels;
import jg.hs.mcp.service.ApplicationStatusService;
import jg.hs.mcp.service.DiscoveryService;
import jg.hs.mcp.service.HostMonitoringService;
import jg.hs.mcp.service.NginxMonitoringService;
import jg.hs.mcp.service.TraceCorrelationService;
import org.springframework.ai.mcp.annotation.McpTool;
import org.springframework.ai.mcp.annotation.McpToolParam;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class DiagnosticTools {

    private final HostMonitoringService hostMonitoringService;
    private final NginxMonitoringService nginxMonitoringService;
    private final ApplicationStatusService applicationStatusService;
    private final TraceCorrelationService traceCorrelationService;
    private final DiscoveryService discoveryService;

    public DiagnosticTools(
            HostMonitoringService hostMonitoringService,
            NginxMonitoringService nginxMonitoringService,
            ApplicationStatusService applicationStatusService,
            TraceCorrelationService traceCorrelationService,
            DiscoveryService discoveryService) {
        this.hostMonitoringService = hostMonitoringService;
        this.nginxMonitoringService = nginxMonitoringService;
        this.applicationStatusService = applicationStatusService;
        this.traceCorrelationService = traceCorrelationService;
        this.discoveryService = discoveryService;
    }

    @McpTool(
            name = "get_host_overview",
            description = "Get host system health overview from node-exporter (via Prometheus): CPU usage %, load average (1m/5m/15m), memory usage, disk/filesystem usage per mountpoint, disk I/O busy %, network RX/TX rate, and uptime.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<DiagnosticModels.HostOverviewResult> getHostOverview(
            @McpToolParam(description = "Optional substring filter for node-exporter instance label (leave empty for all hosts)", required = false)
            String instance,
            @McpToolParam(description = "Rate calculation window, e.g. '5m', '15m', '1h' (default: '5m')", required = false)
            String window) {
        return hostMonitoringService.getHostOverview(instance, window);
    }

    @McpTool(
            name = "get_nginx_overview",
            description = "Get host Nginx status overview from nginx-exporter stub_status metrics (via Prometheus): up status, active/reading/writing/waiting connections, request rate (RPS), accepted/handled connection rate, and dropped connection rate.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<DiagnosticModels.NginxOverviewResult> getNginxOverview(
            @McpToolParam(description = "Optional substring filter for nginx-exporter instance label (leave empty for all Nginx instances)", required = false)
            String instance,
            @McpToolParam(description = "Rate calculation window, e.g. '5m', '15m', '1h' (default: '5m')", required = false)
            String window) {
        return nginxMonitoringService.getNginxOverview(instance, window);
    }

    @McpTool(
            name = "get_application_status",
            description = "Get a unified cross-signal health snapshot for a specific application/service combining Prometheus targets & RED/resource metrics, recent ERROR logs from Loki, and recent/error traces from Tempo.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<DiagnosticModels.ApplicationStatusResult> getApplicationStatus(
            @McpToolParam(description = "Application/service/job name (substring match supported, e.g. 'order-api')", required = true)
            String service,
            @McpToolParam(description = "Lookback window for logs and traces, e.g. '15m', '1h', '6h' (default: '15m')", required = false)
            String window) {
        return applicationStatusService.getApplicationStatus(service, window);
    }

    @McpTool(
            name = "investigate_trace",
            description = "Fetch a full distributed trace span tree from Tempo by traceId and automatically correlate logs containing that traceId from Loki.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<DiagnosticModels.TraceInvestigationResult> investigateTrace(
            @McpToolParam(description = "Distributed trace ID to investigate", required = true)
            String traceId,
            @McpToolParam(description = "Fallback Loki log lookback window if trace timestamp is unavailable, e.g. '1h', '6h', '24h' (default: '6h')", required = false)
            String logLookback) {
        return traceCorrelationService.investigateTrace(traceId, logLookback);
    }

    @McpTool(
            name = "get_promtail_status",
            description = "Check Promtail log-shipping pipeline health: readiness, active targets/files summary, and promtail_* Prometheus metrics (active files, read bytes/s, sent/dropped entries/s).",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<DiagnosticModels.PromtailStatusResult> getPromtailStatus() {
        return discoveryService.getPromtailStatus();
    }
}