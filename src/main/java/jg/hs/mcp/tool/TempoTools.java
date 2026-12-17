package jg.hs.mcp.tool;

import jg.hs.mcp.client.TempoClient;
import jg.hs.mcp.model.TempoModels;
import org.springframework.ai.mcp.annotation.McpTool;
import org.springframework.ai.mcp.annotation.McpToolParam;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class TempoTools {

    private final TempoClient tempoClient;

    public TempoTools(TempoClient tempoClient) {
        this.tempoClient = tempoClient;
    }

    @McpTool(
            name = "tempo_search_traces",
            description = "Search distributed traces in Tempo using either a raw TraceQL query or convenient filters (serviceName, status, minDuration, maxDuration).",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<TempoModels.TraceSearchResult> tempoSearchTraces(
            @McpToolParam(description =
                    "Optional raw TraceQL expression, e.g. '{ resource.service.name=\"api\" && status=error }'. " +
                            "Overrides filter params if provided.", required = false)
            String traceql,
            @McpToolParam(description = "Optional service name filter (resource.service.name)", required = false)
            String serviceName,
            @McpToolParam(description = "Optional minimum duration filter, e.g. '200ms', '1s'", required = false)
            String minDuration,
            @McpToolParam(description = "Optional maximum duration filter, e.g. '5s'", required = false)
            String maxDuration,
            @McpToolParam(description = "Optional span status filter: 'error', 'ok', or 'unset'", required = false)
            String status,
            @McpToolParam(description = "Start time: relative ('15m', 'now-1h'), ISO-8601, or epoch (default: now-15m)", required = false)
            String start,
            @McpToolParam(description = "End time: 'now', ISO-8601, or epoch (default: now)", required = false)
            String end,
            @McpToolParam(description = "Maximum traces to return (default: 20, max: 100)", required = false)
            Integer limit) {
        return tempoClient.searchTraces(traceql, serviceName, minDuration, maxDuration, status, start, end, limit);
    }

    @McpTool(
            name = "tempo_get_trace",
            description = "Retrieve a full trace by traceId from Tempo as a compact span tree with services, operations, durationMs, status, and key attributes.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<TempoModels.TraceDetailResult> tempoGetTrace(
            @McpToolParam(description = "Trace ID to fetch", required = true)
            String traceId) {
        return tempoClient.getTrace(traceId);
    }

    @McpTool(
            name = "tempo_tag_values",
            description = "List available Tempo trace tags (when tag is omitted) or values for a specific tag (e.g. 'service.name', 'http.method', 'http.status_code').",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<TempoModels.TagValuesResult> tempoTagValues(
            @McpToolParam(description = "Tag name to inspect; omit to list all available tags", required = false)
            String tag) {
        return tempoClient.getTagValues(tag);
    }
}