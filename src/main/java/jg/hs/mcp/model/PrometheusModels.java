package jg.hs.mcp.model;

import java.util.List;
import java.util.Map;

public final class PrometheusModels {

    private PrometheusModels() {
    }

    public record InstantQueryResult(
            String query,
            String resultType,
            int totalSeries,
            int returnedSeries,
            boolean truncated,
            List<InstantSample> samples,
            String error
    ) {

    }

    public record InstantSample(
            Map<String, String> labels,
            String timestamp,
            Double value,
            String rawValue
    ) {

    }

    public record RangeQueryResult(
            String query,
            String start,
            String end,
            String step,
            int totalSeries,
            int returnedSeries,
            boolean truncated,
            List<RangeSeries> series,
            String error) {

    }

    public record RangeSeries(
            Map<String, String> labels,
            int totalPoints,
            Double min,
            Double max,
            Double avg,
            Double latest,
            String latestTimestamp,
            List<DataPoint> sampledPoints
    ) {

    }

    public record DataPoint(String timestamp, Double value) {

    }

    public record ScrapeTargetsResult(
            int activeTotal,
            int upCount,
            int downCount,
            List<ScrapeTarget> targets,
            String error
    ) {

    }

    public record ScrapeTarget(
            String job,
            String instance,
            String health,
            String scrapeUrl,
            String lastScrape,
            Double lastScrapeDurationSeconds,
            String lastError,
            Map<String, String> labels
    ) {

    }

    public record MetricSearchResult(
            String pattern,
            int totalMatched,
            int returned,
            boolean truncated,
            List<MetricMetadata> metrics,
            String error
    ) {

    }

    public record MetricMetadata(String name, String type, String help) {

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

    public record AlertsResult(
            int total,
            List<AlertItem> alerts,
            String error
    ) {

    }

    public record AlertItem(
            String source,
            String name,
            String state,
            String severity,
            String summary,
            String activeAt,
            Map<String, String> labels
    ) {

    }
}
