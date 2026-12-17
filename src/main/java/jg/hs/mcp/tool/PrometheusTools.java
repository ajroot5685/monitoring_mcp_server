package jg.hs.mcp.tool;

import jg.hs.mcp.client.PrometheusClient;
import jg.hs.mcp.model.PrometheusModels;
import org.springframework.ai.mcp.annotation.McpTool;
import org.springframework.ai.mcp.annotation.McpToolParam;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class PrometheusTools {

    private final PrometheusClient prometheusClient;

    public PrometheusTools(PrometheusClient prometheusClient) {
        this.prometheusClient = prometheusClient;
    }

    @McpTool(
            name = "prometheus_query",
            description = "Execute a PromQL instant query against Prometheus (covers application metrics, node-exporter host metrics, nginx-exporter metrics, and any other scraped target).",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<PrometheusModels.InstantQueryResult> prometheusQuery(
            @McpToolParam(description = "PromQL expression to evaluate", required = true)
            String promql,
            @McpToolParam(description = "Optional evaluation timestamp: ISO-8601, relative ('now-5m'), or epoch seconds (default: now)", required = false)
            String time) {
        return prometheusClient.query(promql, time);
    }

    @McpTool(
            name = "prometheus_query_range",
            description = "Execute a PromQL range query over a time interval. Returns compact per-series summary statistics (min, max, avg, latest) plus downsampled data points.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<PrometheusModels.RangeQueryResult> prometheusQueryRange(
            @McpToolParam(description = "PromQL expression to evaluate over the time range", required = true)
            String promql,
            @McpToolParam(description = "Range start time: relative ('15m', 'now-1h', '24h'), ISO-8601, or epoch seconds (default: now-15m)", required = false)
            String start,
            @McpToolParam(description = "Range end time: 'now', ISO-8601, or epoch seconds (default: now)", required = false)
            String end,
            @McpToolParam(description = "Optional step duration, e.g. '30s', '1m', '5m' (auto-calculated if omitted)", required = false)
            String step) {
        return prometheusClient.queryRange(promql, start, end, step);
    }

    @McpTool(
            name = "prometheus_search_metrics",
            description = "Search available Prometheus metric names by regex pattern and return their type and help descriptions.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<PrometheusModels.MetricSearchResult> prometheusSearchMetrics(
            @McpToolParam(description = "Case-insensitive regex pattern to filter metric names, e.g. 'nginx_.*', 'node_memory', 'http_server'", required = false)
            String pattern,
            @McpToolParam(description = "Maximum number of metrics to return (default: 50, max: 200)", required = false)
            Integer limit) {
        return prometheusClient.searchMetrics(pattern, limit);
    }

    @McpTool(
            name = "prometheus_label_values",
            description = "List values for a given Prometheus label (e.g. 'job', 'instance', 'mountpoint', 'status'), optionally filtered by a series selector.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<PrometheusModels.LabelValuesResult> prometheusLabelValues(
            @McpToolParam(description = "Label name to inspect, e.g. 'job', 'instance', 'device'", required = true)
            String label,
            @McpToolParam(description = "Optional Prometheus series selector match[], e.g. 'node_cpu_seconds_total'", required = false)
            String match) {
        return prometheusClient.getLabelValues(label, match);
    }
}