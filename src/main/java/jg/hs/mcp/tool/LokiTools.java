package jg.hs.mcp.tool;

import jg.hs.mcp.client.LokiClient;
import jg.hs.mcp.model.LokiModels;
import org.springframework.ai.mcp.annotation.McpTool;
import org.springframework.ai.mcp.annotation.McpToolParam;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class LokiTools {

    private final LokiClient lokiClient;

    public LokiTools(LokiClient lokiClient) {
        this.lokiClient = lokiClient;
    }

    @McpTool(
            name = "loki_query_logs",
            description = "Execute a LogQL query against Loki (logs shipped by Promtail). Supports both log stream queries (e.g. '{job=\"nginx\"} |= \"error\"') and LogQL metric queries (e.g. 'sum by (job) (rate({job=~\".+\"}[5m]))').",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<LokiModels.LogQueryResult> lokiQueryLogs(
            @McpToolParam(description = "LogQL query expression", required = true)
            String logql,
            @McpToolParam(description = "Start time: relative ('15m', 'now-1h', '24h'), ISO-8601, or epoch (default: now-15m)", required = false)
            String start,
            @McpToolParam(description = "End time: 'now', ISO-8601, or epoch (default: now)", required = false)
            String end,
            @McpToolParam(description = "Maximum log lines to return (default: 100, max: 500)", required = false)
            Integer limit,
            @McpToolParam(description = "Sort order: 'backward' (newest first, default) or 'forward' (oldest first)", required = false)
            String direction) {
        return lokiClient.queryRange(logql, start, end, limit, direction);
    }

    @McpTool(
            name = "loki_label_values",
            description = "List all available Loki label names (when label is omitted) or all values for a specific Loki label (e.g. 'job', 'filename', 'container', 'service_name').",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<LokiModels.LabelValuesResult> lokiLabelValues(
            @McpToolParam(description = "Label name to fetch values for; omit or leave blank to list all label names", required = false)
            String label,
            @McpToolParam(description = "Optional start time (default: now-6h)", required = false)
            String start,
            @McpToolParam(description = "Optional end time (default: now)", required = false)
            String end) {
        return lokiClient.getLabelValues(label, start, end);
    }
}