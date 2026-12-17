package jg.hs.mcp.model;

import java.util.List;
import java.util.Map;

public final class TempoModels {

    private TempoModels() {
    }

    public record TraceSearchResult(
            String query,
            String start,
            String end,
            int totalFound,
            int returned,
            boolean truncated,
            List<TraceSummary> traces,
            String error
    ) {

    }

    public record TraceSummary(
            String traceId,
            String rootServiceName,
            String rootTraceName,
            String startTime,
            Double durationMs,
            Integer matchedSpanCount
    ) {

    }

    public record TraceDetailResult(
            String traceId,
            String rootService,
            String rootOperation,
            Double totalDurationMs,
            int totalSpans,
            int errorSpans,
            boolean truncated,
            List<String> services,
            List<SpanSummary> spans,
            String error
    ) {

    }

    public record SpanSummary(
            String spanId,
            String parentSpanId,
            String service,
            String name,
            String kind,
            String startTime,
            Double durationMs,
            String statusCode,
            String statusMessage,
            Map<String, String> attributes
    ) {

    }

    public record TagValuesResult(
            String tag,
            int total,
            int returned,
            boolean truncated,
            List<String> values,
            String error
    ) {

    }
}
