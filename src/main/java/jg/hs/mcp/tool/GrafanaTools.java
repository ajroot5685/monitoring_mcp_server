package jg.hs.mcp.tool;

import java.util.Arrays;
import java.util.List;
import jg.hs.mcp.client.GrafanaClient;
import jg.hs.mcp.model.GrafanaModels;
import org.springframework.ai.mcp.annotation.McpTool;
import org.springframework.ai.mcp.annotation.McpToolParam;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Mono;

@Component
public class GrafanaTools {

    private final GrafanaClient grafanaClient;

    public GrafanaTools(GrafanaClient grafanaClient) {
        this.grafanaClient = grafanaClient;
    }

    @McpTool(
            name = "grafana_list_datasources",
            description = "List configured Grafana datasources (Prometheus, Loki, Tempo, etc.) with UID, name, type, and URL.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<GrafanaModels.DatasourcesResult> grafanaListDatasources() {
        return grafanaClient.listDatasources();
    }

    @McpTool(
            name = "grafana_search_dashboards",
            description = "Search Grafana dashboards by title or tag to find existing monitoring views and their UIDs.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<GrafanaModels.DashboardSearchResult> grafanaSearchDashboards(
            @McpToolParam(description = "Optional search query matching dashboard title", required = false)
            String query,
            @McpToolParam(description = "Optional tag filter", required = false)
            String tag,
            @McpToolParam(description = "Maximum dashboards to return (default: 20, max: 100)", required = false)
            Integer limit) {
        return grafanaClient.searchDashboards(query, tag, limit);
    }

    @McpTool(
            name = "grafana_get_dashboard_queries",
            description = "Fetch a Grafana dashboard by UID and extract only panel titles, datasources, and underlying PromQL/LogQL queries (stripping visual layout noise) so you can reuse existing queries.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<GrafanaModels.DashboardQueriesResult> grafanaGetDashboardQueries(
            @McpToolParam(description = "Grafana dashboard UID (obtain via grafana_search_dashboards)", required = true)
            String uid) {
        return grafanaClient.getDashboardQueries(uid);
    }

    @McpTool(
            name = "grafana_get_annotations",
            description = "Fetch Grafana annotations (such as deployments, releases, or incident markers) in a time range.",
            annotations = @McpTool.McpAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true, openWorldHint = false))
    public Mono<GrafanaModels.AnnotationsResult> grafanaGetAnnotations(
            @McpToolParam(description = "Start time: relative ('24h', 'now-7d'), ISO-8601, or epoch (default: now-24h)", required = false)
            String from,
            @McpToolParam(description = "End time: 'now', ISO-8601, or epoch (default: now)", required = false)
            String to,
            @McpToolParam(description = "Optional comma-separated tags to filter annotations", required = false)
            String tags,
            @McpToolParam(description = "Maximum annotations to return (default: 20, max: 100)", required = false)
            Integer limit) {
        List<String> tagList = StringUtils.hasText(tags)
                ? Arrays.stream(tags.split(",")).map(String::trim).filter(StringUtils::hasText).toList()
                : List.of();
        return grafanaClient.getAnnotations(from, to, tagList, limit);
    }
}