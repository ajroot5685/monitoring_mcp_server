package jg.hs.mcp.model;

import java.util.List;
import java.util.Map;

public final class LokiModels {

    private LokiModels() {
    }

    public record LogQueryResult(
            String query,
            String resultType,
            String start,
            String end,
            int returnedEntries,
            boolean truncated,
            List<LogEntry> entries,
            List<MetricSeries> metricSeries,
            String error
    ) {

    }

    public record LogEntry(
            String timestamp,
            Map<String, String> labels,
            String line
    ) {

    }

    public record MetricSeries(
            Map<String, String> labels,
            Double min,
            Double max,
            Double avg,
            Double latest
    ) {

    }

    public record LabelValuesResult(
            String label,
            int total,
            int returned,
            boolean truncated,
            List<String> values,
            String error
    ) {

    }
}
