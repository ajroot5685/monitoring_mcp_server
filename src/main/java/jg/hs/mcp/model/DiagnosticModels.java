package jg.hs.mcp.model;

import java.util.List;
import java.util.Map;

public final class DiagnosticModels {

    private DiagnosticModels() {
    }

    public record ComponentHealth(
            String component,
            String url,
            boolean enabled,
            boolean healthy,
            long latencyMs,
            String detail
    ) {
    }

    public record StackHealthResult(
            boolean allHealthy,
            List<ComponentHealth> components
    ) {
    }

    public record ObservabilityInventory(
            List<String> prometheusJobs,
            List<String> prometheusInstances,
            List<String> lokiLabels,
            List<String> lokiJobs,
            List<String> tempoServices,
            List<String> warnings
    ) {
    }

    public record HostOverviewResult(
            String window,
            List<HostSnapshot> hosts,
            List<String> warnings
    ) {
    }

    public record HostSnapshot(
            String instance,
            Double cpuUsagePercent,
            Double load1m,
            Double load5m,
            Double load15m,
            Double memoryTotalGb,
            Double memoryUsedGb,
            Double memoryUsagePercent,
            Double memoryAvailableGb,
            Double uptimeHours,
            Double networkRxBytesPerSec,
            Double networkTxBytesPerSec,
            Double diskIoBusyPercent,
            List<FilesystemUsage> filesystems
    ) {
    }

    public record FilesystemUsage(
            String mountpoint,
            String fstype,
            Double totalGb,
            Double usedGb,
            Double availableGb,
            Double usagePercent
    ) {
    }

    public record NginxOverviewResult(
            String window,
            List<NginxSnapshot> instances,
            List<String> warnings
    ) {
    }

    public record NginxSnapshot(
            String instance,
            Boolean up,
            Double activeConnections,
            Double readingConnections,
            Double writingConnections,
            Double waitingConnections,
            Double requestsPerSecond,
            Double connectionsAcceptedPerSecond,
            Double connectionsHandledPerSecond,
            Double droppedConnectionsPerSecond
    ) {
    }

    public record ApplicationStatusResult(
            String service,
            String window,
            List<PrometheusModels.ScrapeTarget> matchingTargets,
            Map<String, Object> metrics,
            LogSnapshot logs,
            TraceSnapshot traces,
            List<String> warnings
    ) {
    }

    public record LogSnapshot(
            String queryUsed,
            int errorLogCount,
            List<LokiModels.LogEntry> recentErrorSamples,
            String error
    ) {
    }

    public record TraceSnapshot(
            int recentTraceCount,
            int errorTraceCount,
            List<TempoModels.TraceSummary> recentTraces,
            List<TempoModels.TraceSummary> errorTraces,
            String error
    ) {
    }

    public record TraceInvestigationResult(
            String traceId,
            TempoModels.TraceDetailResult trace,
            LokiModels.LogQueryResult correlatedLogs,
            List<String> warnings
    ) {
    }

    public record PromtailStatusResult(
            boolean ready,
            String url,
            String readyDetail,
            Map<String, Double> metrics,
            String targetsSummary,
            List<String> warnings
    ) {
    }
}
