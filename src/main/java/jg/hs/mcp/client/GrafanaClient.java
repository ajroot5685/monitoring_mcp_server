package jg.hs.mcp.client;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import jg.hs.mcp.config.MonitoringProperties;
import jg.hs.mcp.model.DiagnosticModels.ComponentHealth;
import jg.hs.mcp.model.GrafanaModels;
import jg.hs.mcp.model.PrometheusModels;
import jg.hs.mcp.util.TimeUtils;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
public class GrafanaClient {

    private final WebClient webClient;
    private final MonitoringProperties properties;
    private final ObjectMapper objectMapper;

    public GrafanaClient(
            @Qualifier("grafanaWebClient") WebClient webClient,
            MonitoringProperties properties,
            ObjectMapper objectMapper) {
        this.webClient = webClient;
        this.properties = properties;
        this.objectMapper = objectMapper;
    }

    public Mono<ComponentHealth> checkHealth() {
        return ClientSupport.checkHealth(webClient, properties.getGrafana(), "grafana", "/api/health");
    }

    public Mono<GrafanaModels.DatasourcesResult> listDatasources() {
        if (!properties.getGrafana().isEnabled()) {
            return Mono.just(new GrafanaModels.DatasourcesResult(0, List.of(), "Grafana is disabled"));
        }
        return webClient.get()
                .uri("/api/datasources")
                .retrieve()
                .bodyToMono(String.class)
                .map(this::parseDatasources)
                .onErrorResume(ex -> Mono.just(new GrafanaModels.DatasourcesResult(
                        0, List.of(), ClientSupport.formatError(ex))));
    }

    public Mono<GrafanaModels.DashboardSearchResult> searchDashboards(String query, String tag, Integer limit) {
        if (!properties.getGrafana().isEnabled()) {
            return Mono.just(new GrafanaModels.DashboardSearchResult(query, 0, List.of(), "Grafana is disabled"));
        }

        int effectiveLimit = limit != null && limit > 0
                ? Math.min(limit, 100)
                : properties.getLimits().getMaxSearchResults();

        return webClient.get()
                .uri(uriBuilder -> {
                    var b = uriBuilder.path("/api/search")
                            .queryParam("type", "dash-db")
                            .queryParam("limit", "{limit}");
                    List<Object> vars = new ArrayList<>();
                    vars.add(String.valueOf(effectiveLimit));
                    if (StringUtils.hasText(query)) {
                        b.queryParam("query", "{query}");
                        vars.add(query.trim());
                    }
                    if (StringUtils.hasText(tag)) {
                        b.queryParam("tag", "{tag}");
                        vars.add(tag.trim());
                    }
                    return b.build(vars.toArray());
                })
                .retrieve()
                .bodyToMono(String.class)
                .map(body -> parseDashboardSearch(query, body))
                .onErrorResume(ex -> Mono.just(new GrafanaModels.DashboardSearchResult(
                        query, 0, List.of(), ClientSupport.formatError(ex))));
    }

    public Mono<GrafanaModels.DashboardQueriesResult> getDashboardQueries(String uid) {
        if (!properties.getGrafana().isEnabled()) {
            return Mono.just(new GrafanaModels.DashboardQueriesResult(
                    uid, null, List.of(), 0, List.of(), "Grafana is disabled"));
        }
        if (!StringUtils.hasText(uid)) {
            return Mono.just(new GrafanaModels.DashboardQueriesResult(
                    uid, null, List.of(), 0, List.of(), "dashboard uid must not be empty"));
        }
        return webClient.get()
                .uri("/api/dashboards/uid/{uid}", uid.trim())
                .retrieve()
                .bodyToMono(String.class)
                .map(body -> parseDashboardQueries(uid.trim(), body))
                .onErrorResume(ex -> Mono.just(new GrafanaModels.DashboardQueriesResult(
                        uid, null, List.of(), 0, List.of(), ClientSupport.formatError(ex))));
    }

    public Mono<GrafanaModels.AnnotationsResult> getAnnotations(
            String from, String to, List<String> tags, Integer limit) {
        if (!properties.getGrafana().isEnabled()) {
            return Mono.just(new GrafanaModels.AnnotationsResult(0, List.of(), "Grafana is disabled"));
        }
        Instant toInstant;
        Instant fromInstant;
        try {
            toInstant = TimeUtils.parseTime(to, Instant.now());
            fromInstant = TimeUtils.parseTime(from, toInstant.minus(Duration.ofHours(24)));
            if (!fromInstant.isBefore(toInstant)) {
                return Mono.just(new GrafanaModels.AnnotationsResult(0, List.of(), "from must be before to"));
            }
        } catch (IllegalArgumentException e) {
            return Mono.just(new GrafanaModels.AnnotationsResult(0, List.of(), e.getMessage()));
        }
        int effectiveLimit = limit != null && limit > 0
                ? Math.min(limit, 100)
                : properties.getLimits().getMaxSearchResults();

        return webClient.get()
                .uri(uriBuilder -> {
                    var b = uriBuilder.path("/api/annotations")
                            .queryParam("from", "{from}")
                            .queryParam("to", "{to}")
                            .queryParam("limit", "{limit}");
                    List<Object> vars = new ArrayList<>();
                    vars.add(String.valueOf(fromInstant.toEpochMilli()));
                    vars.add(String.valueOf(toInstant.toEpochMilli()));
                    vars.add(String.valueOf(effectiveLimit));
                    if (tags != null) {
                        int idx = 0;
                        for (String t : tags) {
                            if (StringUtils.hasText(t)) {
                                b.queryParam("tags", "{tag" + idx + "}");
                                vars.add(t.trim());
                                idx++;
                            }
                        }
                    }
                    return b.build(vars.toArray());
                })
                .retrieve()
                .bodyToMono(String.class)
                .map(this::parseAnnotations)
                .onErrorResume(ex -> Mono.just(new GrafanaModels.AnnotationsResult(
                        0, List.of(), ClientSupport.formatError(ex))));
    }

    public Mono<PrometheusModels.AlertsResult> getAlerts() {
        if (!properties.getGrafana().isEnabled()) {
            return Mono.just(new PrometheusModels.AlertsResult(0, List.of(), "Grafana is disabled"));
        }
        return webClient.get()
                .uri("/api/alertmanager/grafana/api/v2/alerts")
                .retrieve()
                .bodyToMono(String.class)
                .map(this::parseGrafanaAlerts)
                .onErrorResume(ex -> Mono.just(new PrometheusModels.AlertsResult(
                        0, List.of(), ClientSupport.formatError(ex))));
    }

    private GrafanaModels.DatasourcesResult parseDatasources(String body) {
        JsonNode root = objectMapper.readTree(body);
        List<GrafanaModels.DatasourceSummary> list = new ArrayList<>();
        if (root.isArray()) {
            for (JsonNode ds : root) {
                list.add(new GrafanaModels.DatasourceSummary(
                        ds.path("id").asLong(0),
                        ds.path("uid").asString(""),
                        ds.path("name").asString(""),
                        ds.path("type").asString(""),
                        ds.path("url").asString(""),
                        ds.path("isDefault").asBoolean(false)));
            }
        }
        return new GrafanaModels.DatasourcesResult(list.size(), list, null);
    }

    private GrafanaModels.DashboardSearchResult parseDashboardSearch(String query, String body) {
        JsonNode root = objectMapper.readTree(body);
        List<GrafanaModels.DashboardSummary> list = new ArrayList<>();
        if (root.isArray()) {
            for (JsonNode d : root) {
                List<String> tags = new ArrayList<>();
                if (d.path("tags").isArray()) {
                    for (JsonNode t : d.path("tags")) {
                        tags.add(t.asString(""));
                    }
                }
                list.add(new GrafanaModels.DashboardSummary(
                        d.path("uid").asString(""),
                        d.path("title").asString(""),
                        d.path("folderTitle").asString("General"),
                        d.path("url").asString(""),
                        tags));
            }
        }
        return new GrafanaModels.DashboardSearchResult(query, list.size(), list, null);
    }

    private GrafanaModels.DashboardQueriesResult parseDashboardQueries(String uid, String body) {
        JsonNode root = objectMapper.readTree(body);
        JsonNode dashboard = root.path("dashboard");
        String title = dashboard.path("title").asString("");
        List<String> tags = new ArrayList<>();
        if (dashboard.path("tags").isArray()) {
            for (JsonNode t : dashboard.path("tags")) {
                tags.add(t.asString(""));
            }
        }
        List<GrafanaModels.PanelQuery> panels = new ArrayList<>();
        collectPanels(dashboard.path("panels"), panels);
        return new GrafanaModels.DashboardQueriesResult(uid, title, tags, panels.size(), panels, null);
    }

    private void collectPanels(JsonNode panelsNode, List<GrafanaModels.PanelQuery> out) {
        if (!panelsNode.isArray()) {
            return;
        }
        for (JsonNode panel : panelsNode) {
            if (panel.has("panels") && panel.path("panels").isArray()) {
                collectPanels(panel.path("panels"), out);
            }
            List<String> expressions = new ArrayList<>();
            JsonNode targets = panel.path("targets");
            if (targets.isArray()) {
                for (JsonNode target : targets) {
                    String expr = firstNonEmpty(
                            target.path("expr").asString(""),
                            target.path("query").asString(""),
                            target.path("rawSql").asString(""));
                    if (!expr.isEmpty()) {
                        expressions.add(TimeUtils.truncate(expr, 400));
                    }
                }
            }
            if (!expressions.isEmpty()) {
                JsonNode ds = panel.path("datasource");
                String dsLabel = ds.isObject()
                        ? firstNonEmpty(ds.path("uid").asString(""), ds.path("type").asString(""))
                        : ds.asString("");
                out.add(new GrafanaModels.PanelQuery(
                        panel.path("title").asString("Untitled Panel"),
                        panel.path("type").asString(""),
                        dsLabel,
                        expressions));
            }
        }
    }

    private GrafanaModels.AnnotationsResult parseAnnotations(String body) {
        JsonNode root = objectMapper.readTree(body);
        List<GrafanaModels.AnnotationItem> list = new ArrayList<>();
        if (root.isArray()) {
            for (JsonNode a : root) {
                List<String> tags = new ArrayList<>();
                if (a.path("tags").isArray()) {
                    for (JsonNode t : a.path("tags")) {
                        tags.add(t.asString(""));
                    }
                }
                long timeMs = a.path("time").asLong(0);
                long timeEndMs = a.path("timeEnd").asLong(0);
                list.add(new GrafanaModels.AnnotationItem(
                        a.path("id").asLong(0),
                        timeMs > 0 ? Instant.ofEpochMilli(timeMs).toString() : null,
                        timeEndMs > 0 && timeEndMs != timeMs ? Instant.ofEpochMilli(timeEndMs).toString() : null,
                        TimeUtils.truncate(a.path("text").asString(""), 300),
                        tags,
                        a.path("dashboardUID").asString(null)));
            }
        }
        return new GrafanaModels.AnnotationsResult(list.size(), list, null);
    }

    private PrometheusModels.AlertsResult parseGrafanaAlerts(String body) {
        JsonNode root = objectMapper.readTree(body);
        List<PrometheusModels.AlertItem> items = new ArrayList<>();
        if (root.isArray()) {
            for (JsonNode a : root) {
                Map<String, String> labels = ClientSupport.toStringMap(a.path("labels"));
                Map<String, String> annotations = ClientSupport.toStringMap(a.path("annotations"));
                String state = a.path("status").path("state").asString("active");
                String summary = firstNonEmpty(
                        annotations.getOrDefault("summary", ""),
                        annotations.getOrDefault("description", ""),
                        annotations.getOrDefault("message", ""));
                items.add(new PrometheusModels.AlertItem(
                        "grafana",
                        labels.getOrDefault("alertname", "unknown"),
                        state,
                        labels.getOrDefault("severity", ""),
                        summary,
                        a.path("startsAt").asString(""),
                        labels));
            }
        }
        return new PrometheusModels.AlertsResult(items.size(), items, null);
    }

    private static String firstNonEmpty(String... values) {
        for (String v : values) {
            if (StringUtils.hasText(v)) {
                return v;
            }
        }
        return "";
    }
}