package jg.hs.mcp;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import jg.hs.mcp.client.GrafanaClient;
import jg.hs.mcp.client.LokiClient;
import jg.hs.mcp.client.PrometheusClient;
import jg.hs.mcp.client.PromtailClient;
import jg.hs.mcp.client.TempoClient;
import jg.hs.mcp.config.MonitoringProperties;
import jg.hs.mcp.config.WebClientConfig;
import jg.hs.mcp.model.DiagnosticModels;
import jg.hs.mcp.model.GrafanaModels;
import jg.hs.mcp.model.LokiModels;
import jg.hs.mcp.model.PrometheusModels;
import jg.hs.mcp.service.ApplicationStatusService;
import jg.hs.mcp.service.DiscoveryService;
import jg.hs.mcp.service.HostMonitoringService;
import jg.hs.mcp.service.NginxMonitoringService;
import jg.hs.mcp.service.TraceCorrelationService;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;
import tools.jackson.databind.ObjectMapper;

class ObservabilityIntegrationTest {

    private static HttpServer server;
    private static PrometheusClient prometheusClient;
    private static LokiClient lokiClient;
    private static TempoClient tempoClient;
    private static GrafanaClient grafanaClient;
    private static PromtailClient promtailClient;
    private static DiscoveryService discoveryService;
    private static HostMonitoringService hostMonitoringService;
    private static NginxMonitoringService nginxMonitoringService;
    private static ApplicationStatusService applicationStatusService;
    private static TraceCorrelationService traceCorrelationService;

    @BeforeAll
    static void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        registerHandlers(server);
        server.start();

        String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
        MonitoringProperties props = new MonitoringProperties();
        props.setPrometheus(MonitoringProperties.EndpointConfig.of(baseUrl + "/prom", Duration.ofSeconds(5)));
        props.setLoki(MonitoringProperties.EndpointConfig.of(baseUrl + "/loki", Duration.ofSeconds(5)));
        props.setTempo(MonitoringProperties.EndpointConfig.of(baseUrl + "/tempo", Duration.ofSeconds(5)));
        props.setGrafana(MonitoringProperties.EndpointConfig.of(baseUrl + "/grafana", Duration.ofSeconds(5)));
        props.setPromtail(MonitoringProperties.EndpointConfig.of(baseUrl + "/promtail", Duration.ofSeconds(5)));
        props.getLimits().setMaxLogLineLength(40);
        props.getLimits().setMaxSamplePointsPerSeries(3);

        WebClient.Builder builder = WebClient.builder();
        ObjectMapper mapper = new ObjectMapper();

        prometheusClient = new PrometheusClient(WebClientConfig.createClient(builder, props.getPrometheus(), 4), props,
                mapper);
        lokiClient = new LokiClient(WebClientConfig.createClient(builder, props.getLoki(), 4), props, mapper);
        tempoClient = new TempoClient(WebClientConfig.createClient(builder, props.getTempo(), 4), props, mapper);
        grafanaClient = new GrafanaClient(WebClientConfig.createClient(builder, props.getGrafana(), 4), props, mapper);
        promtailClient = new PromtailClient(WebClientConfig.createClient(builder, props.getPromtail(), 4), props);

        discoveryService = new DiscoveryService(prometheusClient, lokiClient, tempoClient, grafanaClient,
                promtailClient, props);
        hostMonitoringService = new HostMonitoringService(prometheusClient);
        nginxMonitoringService = new NginxMonitoringService(prometheusClient);
        applicationStatusService = new ApplicationStatusService(prometheusClient, lokiClient, tempoClient);
        traceCorrelationService = new TraceCorrelationService(tempoClient, lokiClient);
    }

    @AfterAll
    static void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void stackHealthAndInventoryAndAlerts() {
        DiagnosticModels.StackHealthResult health = discoveryService.getStackHealth().block();
        assertThat(health).isNotNull();
        assertThat(health.allHealthy()).isTrue();
        assertThat(health.components()).hasSize(5);

        DiagnosticModels.ObservabilityInventory inv = discoveryService.discoverInventory().block();
        assertThat(inv).isNotNull();
        assertThat(inv.prometheusJobs()).contains("node-exporter", "nginx-exporter", "order-api");
        assertThat(inv.lokiLabels()).contains("job", "service_name");
        assertThat(inv.tempoServices()).contains("order-api");

        PrometheusModels.AlertsResult alerts = discoveryService.getActiveAlerts().block();
        assertThat(alerts).isNotNull();
        assertThat(alerts.total()).isEqualTo(2);

        DiagnosticModels.PromtailStatusResult promtail = discoveryService.getPromtailStatus().block();
        assertThat(promtail).isNotNull();
        assertThat(promtail.ready()).isTrue();
        assertThat(promtail.metrics()).containsEntry("activeFiles", 12.0);
        assertThat(promtail.targetsSummary()).contains("/var/log/nginx/access.log");
    }

    @Test
    void hostOverviewCalculatesMetricsAndFilesystems() {
        DiagnosticModels.HostOverviewResult res = hostMonitoringService.getHostOverview(null, "5m").block();
        assertThat(res).isNotNull();
        assertThat(res.hosts()).hasSize(1);
        DiagnosticModels.HostSnapshot host = res.hosts().get(0);
        assertThat(host.instance()).isEqualTo("node-exporter:9100");
        assertThat(host.cpuUsagePercent()).isEqualTo(32.5);
        assertThat(host.load1m()).isEqualTo(1.25);
        assertThat(host.memoryTotalGb()).isEqualTo(16.0);
        assertThat(host.memoryAvailableGb()).isEqualTo(4.0);
        assertThat(host.memoryUsagePercent()).isEqualTo(75.0);
        assertThat(host.filesystems()).hasSize(1);
        assertThat(host.filesystems().get(0).mountpoint()).isEqualTo("/");
        assertThat(host.filesystems().get(0).usagePercent()).isEqualTo(60.0);
    }

    @Test
    void nginxOverviewCalculatesStubStatusMetrics() {
        DiagnosticModels.NginxOverviewResult res = nginxMonitoringService.getNginxOverview(null, "5m").block();
        assertThat(res).isNotNull();
        assertThat(res.instances()).hasSize(1);
        DiagnosticModels.NginxSnapshot nginx = res.instances().get(0);
        assertThat(nginx.instance()).isEqualTo("nginx-exporter:9113");
        assertThat(nginx.up()).isTrue();
        assertThat(nginx.activeConnections()).isEqualTo(42.0);
        assertThat(nginx.requestsPerSecond()).isEqualTo(125.5);
        assertThat(nginx.droppedConnectionsPerSecond()).isEqualTo(0.5);
    }

    @Test
    void applicationStatusAndTraceCorrelation() {
        DiagnosticModels.ApplicationStatusResult app = applicationStatusService
                .getApplicationStatus("order-api", "15m").block();
        assertThat(app).isNotNull();
        assertThat(app.matchingTargets()).hasSize(1);
        assertThat(app.metrics()).containsEntry("upInstances", 1L);
        assertThat(app.logs().errorLogCount()).isEqualTo(1);
        assertThat(app.logs().recentErrorSamples().get(0).line()).endsWith("...");
        assertThat(app.traces().recentTraceCount()).isEqualTo(1);

        DiagnosticModels.TraceInvestigationResult inv = traceCorrelationService
                .investigateTrace("abc123def456", "6h").block();
        assertThat(inv).isNotNull();
        assertThat(inv.trace().totalSpans()).isEqualTo(2);
        assertThat(inv.trace().errorSpans()).isEqualTo(1);
        assertThat(inv.trace().services()).containsExactly("order-api", "payment-db");
        assertThat(inv.correlatedLogs().returnedEntries()).isEqualTo(1);
    }

    @Test
    void prometheusRangeDownsamplingAndGrafanaDashboardExtraction() {
        PrometheusModels.RangeQueryResult range = prometheusClient
                .queryRange("up{job=\"order-api\"}", "now-15m", "now", "1m").block();
        assertThat(range).isNotNull();
        assertThat(range.error()).isNull();
        assertThat(range.series()).hasSize(1);
        PrometheusModels.RangeSeries s = range.series().get(0);
        assertThat(s.totalPoints()).isEqualTo(5);
        assertThat(s.sampledPoints()).hasSize(3);
        assertThat(s.min()).isEqualTo(10.0);
        assertThat(s.max()).isEqualTo(50.0);
        assertThat(s.avg()).isEqualTo(30.0);

        LokiModels.LogQueryResult logs = lokiClient
                .queryRange("{job=\"order-api\"} |= \"ERROR\"", "now-15m", "now", 10, "backward").block();
        assertThat(logs).isNotNull();
        assertThat(logs.error()).isNull();
        assertThat(logs.entries()).hasSize(1);
        assertThat(logs.entries().get(0).line().length()).isLessThanOrEqualTo(40);

        GrafanaModels.DashboardQueriesResult dash = grafanaClient.getDashboardQueries("dash-uid-1").block();
        assertThat(dash).isNotNull();
        assertThat(dash.title()).isEqualTo("Nginx & Host Overview");
        assertThat(dash.panelCount()).isEqualTo(2);
        assertThat(dash.panels().get(0).expressions()).contains("rate(nginx_http_requests_total[5m])");
    }

    @Test
    void partialFailureReturnsWarningsInsteadOfFailing() {
        MonitoringProperties failingProps = new MonitoringProperties();
        String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
        failingProps.setPrometheus(MonitoringProperties.EndpointConfig.of(baseUrl + "/prom", Duration.ofSeconds(2)));
        failingProps.setLoki(MonitoringProperties.EndpointConfig.of(baseUrl + "/loki", Duration.ofSeconds(2)));
        failingProps.setTempo(
                MonitoringProperties.EndpointConfig.of(baseUrl + "/missing-tempo", Duration.ofSeconds(2)));
        failingProps.getGrafana().setEnabled(false);
        failingProps.setPromtail(MonitoringProperties.EndpointConfig.of(baseUrl + "/promtail", Duration.ofSeconds(2)));

        WebClient.Builder builder = WebClient.builder();
        ObjectMapper mapper = new ObjectMapper();
        DiscoveryService partialDiscovery = new DiscoveryService(
                new PrometheusClient(WebClientConfig.createClient(builder, failingProps.getPrometheus(), 4),
                        failingProps, mapper),
                new LokiClient(WebClientConfig.createClient(builder, failingProps.getLoki(), 4), failingProps, mapper),
                new TempoClient(WebClientConfig.createClient(builder, failingProps.getTempo(), 4), failingProps,
                        mapper),
                new GrafanaClient(WebClientConfig.createClient(builder, failingProps.getGrafana(), 4), failingProps,
                        mapper),
                new PromtailClient(WebClientConfig.createClient(builder, failingProps.getPromtail(), 4), failingProps),
                failingProps);

        DiagnosticModels.StackHealthResult health = partialDiscovery.getStackHealth().block();
        assertThat(health).isNotNull();
        assertThat(health.allHealthy()).isFalse();
        assertThat(health.components()).anyMatch(c -> "prometheus".equals(c.component()) && c.healthy());
        assertThat(health.components()).anyMatch(c -> "tempo".equals(c.component()) && !c.healthy());
        assertThat(health.components()).anyMatch(c -> "grafana".equals(c.component()) && !c.enabled());

        DiagnosticModels.ObservabilityInventory inv = partialDiscovery.discoverInventory().block();
        assertThat(inv).isNotNull();
        assertThat(inv.prometheusJobs()).contains("node-exporter");
        assertThat(inv.warnings()).anyMatch(w -> w.startsWith("Tempo services:"));
    }

    @Test
    void codeReviewRegressionsSearchMetricsChronologicalSortAndValidation() {
        PrometheusModels.MetricSearchResult search = prometheusClient.searchMetrics("z_nginx_custom", 10).block();
        assertThat(search).isNotNull();
        assertThat(search.error()).isNull();
        assertThat(search.totalMatched()).isEqualTo(1);
        assertThat(search.metrics().get(0).name()).isEqualTo("z_nginx_custom_total");

        LokiModels.LogQueryResult ordered = lokiClient
                .queryRange("{job=\"sort-test\"}", "now-15m", "now", 10, "forward").block();
        assertThat(ordered).isNotNull();
        assertThat(ordered.entries()).hasSize(2);
        assertThat(ordered.entries().get(0).line()).isEqualTo("first-whole-second");
        assertThat(ordered.entries().get(1).line()).isEqualTo("second-fractional");

        LokiModels.LabelValuesResult badTime = lokiClient.getLabelValues("job", "not-a-time", "now").block();
        assertThat(badTime).isNotNull();
        assertThat(badTime.error()).contains("Unsupported time format");

        var badDuration = tempoClient
                .searchTraces(null, "order-api", "200ms && status=error", null, null, "now-15m", "now", 10).block();
        assertThat(badDuration).isNotNull();
        assertThat(badDuration.error()).contains("Invalid TraceQL duration");

        var badStatus = tempoClient
                .searchTraces(null, "order-api", null, null, "failed", "now-15m", "now", 10).block();
        assertThat(badStatus).isNotNull();
        assertThat(badStatus.error()).contains("Invalid TraceQL status");

        var badRange = grafanaClient.getAnnotations("now", "now-1h", List.of(), 10).block();
        assertThat(badRange).isNotNull();
        assertThat(badRange.error()).contains("from must be before to");

        DiagnosticModels.TraceInvestigationResult inv = traceCorrelationService
                .investigateTrace("abc123def456", "6h").block();
        assertThat(inv).isNotNull();
        assertThat(inv.trace().spans().get(0).spanId()).isEqualTo("span1");
        assertThat(inv.trace().spans().get(1).spanId()).isEqualTo("span2");

        DiagnosticModels.TraceInvestigationResult invWithNowPrefix = traceCorrelationService
                .investigateTrace("missing-trace", "now-1h").block();
        assertThat(invWithNowPrefix).isNotNull();
        assertThat(invWithNowPrefix.correlatedLogs().error()).isNull();
        assertThat(invWithNowPrefix.warnings()).anyMatch(w -> w.startsWith("Tempo:"));

        MonitoringProperties promDownProps = new MonitoringProperties();
        String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
        promDownProps.setPrometheus(
                MonitoringProperties.EndpointConfig.of(baseUrl + "/missing-prom", Duration.ofSeconds(2)));
        promDownProps.setPromtail(MonitoringProperties.EndpointConfig.of(baseUrl + "/promtail", Duration.ofSeconds(2)));
        DiscoveryService promDownDiscovery = new DiscoveryService(
                new PrometheusClient(
                        WebClientConfig.createClient(WebClient.builder(), promDownProps.getPrometheus(), 4),
                        promDownProps, new ObjectMapper()),
                lokiClient, tempoClient, grafanaClient, promtailClient, promDownProps);
        DiagnosticModels.PromtailStatusResult promtailWhenPromDown = promDownDiscovery.getPromtailStatus().block();
        assertThat(promtailWhenPromDown).isNotNull();
        assertThat(promtailWhenPromDown.warnings()).anyMatch(w -> w.startsWith("Prometheus promtail metrics:"));
        assertThat(promtailWhenPromDown.warnings()).noneMatch(w -> w.contains("may not be scraped"));
    }

    @Test
    void grafanaClientSendsBearerTokenWhenConfiguredAndExcludesItFromToString() {
        String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
        MonitoringProperties authProps = new MonitoringProperties();
        authProps.getAuth().setToken("550e8400-e29b-41d4-a716-446655440000");
        MonitoringProperties.EndpointConfig grafanaCfg = MonitoringProperties.EndpointConfig.of(
                baseUrl + "/grafana-auth", Duration.ofSeconds(2));
        grafanaCfg.setBearerToken("  Bearer glsa_test_secret_token  ");
        authProps.setGrafana(grafanaCfg);

        assertThat(grafanaCfg.toString()).doesNotContain("glsa_test_secret_token");
        assertThat(authProps.toString()).doesNotContain("550e8400-e29b-41d4-a716-446655440000");

        GrafanaClient authedClient = new GrafanaClient(
                WebClientConfig.createClient(WebClient.builder(), grafanaCfg, 4), authProps, new ObjectMapper());
        GrafanaModels.DatasourcesResult ok = authedClient.listDatasources().block();
        assertThat(ok).isNotNull();
        assertThat(ok.error()).isNull();
        assertThat(ok.datasources()).hasSize(1);

        MonitoringProperties noAuthProps = new MonitoringProperties();
        noAuthProps.setGrafana(
                MonitoringProperties.EndpointConfig.of(baseUrl + "/grafana-auth", Duration.ofSeconds(2)));
        GrafanaClient unauthedClient = new GrafanaClient(
                WebClientConfig.createClient(WebClient.builder(), noAuthProps.getGrafana(), 4), noAuthProps,
                new ObjectMapper());
        GrafanaModels.DatasourcesResult denied = unauthedClient.listDatasources().block();
        assertThat(denied).isNotNull();
        assertThat(denied.error()).contains("HTTP 401");
    }

    private static void registerHandlers(HttpServer s) {
        s.createContext("/grafana-auth/api/datasources", ex -> {
            String auth = ex.getRequestHeaders().getFirst("Authorization");
            if ("Bearer glsa_test_secret_token".equals(auth)) {
                respond(ex, 200,
                        "[{\"id\":1,\"uid\":\"prom\",\"name\":\"Prometheus\",\"type\":\"prometheus\",\"url\":\"http://prometheus:9090\",\"isDefault\":true}]");
            } else {
                respond(ex, 401, "{\"message\":\"Unauthorized\"}");
            }
        });
        s.createContext("/prom/-/ready", ex -> respond(ex, 200, "Prometheus Server is Ready."));
        s.createContext("/loki/ready", ex -> respond(ex, 200, "ready"));
        s.createContext("/tempo/ready", ex -> respond(ex, 200, "ready"));
        s.createContext("/grafana/api/health", ex -> respond(ex, 200, "{\"database\":\"ok\"}"));
        s.createContext("/promtail/ready", ex -> respond(ex, 200, "Ready"));
        s.createContext("/promtail/targets", ex -> respond(ex, 200,
                "<html><body><h3>/var/log/nginx/access.log</h3></body></html>"));

        s.createContext("/prom/api/v1/targets", ex -> respond(ex, 200, """
                {"status":"success","data":{"activeTargets":[
                {"labels":{"job":"node-exporter","instance":"node-exporter:9100"},"health":"up","scrapeUrl":"http://node-exporter:9100/metrics","lastScrape":"2026-12-17T10:00:00Z","lastScrapeDuration":0.01,"lastError":""},
                {"labels":{"job":"nginx-exporter","instance":"nginx-exporter:9113"},"health":"up","scrapeUrl":"http://nginx-exporter:9113/metrics","lastScrape":"2026-12-17T10:00:00Z","lastScrapeDuration":0.005,"lastError":""},
                {"labels":{"job":"order-api","instance":"order-api:8080"},"health":"up","scrapeUrl":"http://order-api:8080/actuator/prometheus","lastScrape":"2026-12-17T10:00:00Z","lastScrapeDuration":0.02,"lastError":""}
                ]}}"""));

        s.createContext("/prom/api/v1/label/__name__/values", ex -> {
            StringBuilder sb = new StringBuilder("{\"status\":\"success\",\"data\":[");
            for (int i = 0; i < 600; i++) {
                sb.append("\"a_metric_").append(String.format("%04d", i)).append("\",");
            }
            sb.append("\"z_nginx_custom_total\"]}");
            respond(ex, 200, sb.toString());
        });

        s.createContext("/prom/api/v1/metadata", ex -> respond(ex, 200,
                "{\"status\":\"success\",\"data\":{\"z_nginx_custom_total\":[{\"type\":\"counter\",\"help\":\"Custom nginx metric\"}]}}"));
        s.createContext("/prom/api/v1/label/job/values", ex -> respond(ex, 200,
                "{\"status\":\"success\",\"data\":[\"node-exporter\",\"nginx-exporter\",\"order-api\"]}"));
        s.createContext("/prom/api/v1/label/instance/values", ex -> respond(ex, 200,
                "{\"status\":\"success\",\"data\":[\"node-exporter:9100\",\"nginx-exporter:9113\",\"order-api:8080\"]}"));
        s.createContext("/prom/api/v1/alerts", ex -> respond(ex, 200, """
                {"status":"success","data":{"alerts":[
                {"labels":{"alertname":"HighCpu","severity":"warning"},"annotations":{"summary":"CPU > 80%"},"state":"firing","activeAt":"2026-12-17T09:50:00Z"}
                ]}}"""));

        s.createContext("/prom/api/v1/query_range", ex -> respond(ex, 200, """
                {"status":"success","data":{"resultType":"matrix","result":[
                {"metric":{"job":"order-api"},"values":[[1700000000,"10"],[1700000060,"20"],[1700000120,"30"],[1700000180,"40"],[1700000240,"50"]]}
                ]}}"""));

        s.createContext("/prom/api/v1/query", ex -> {
            String q = decodeQueryParam(ex.getRequestURI().getRawQuery(), "query");
            if (q.contains("node_cpu_seconds_total")) {
                respond(ex, 200, vector("node-exporter:9100", "32.5"));
            } else if (q.contains("node_load15")) {
                respond(ex, 200, vector("node-exporter:9100", "0.9"));
            } else if (q.contains("node_load5")) {
                respond(ex, 200, vector("node-exporter:9100", "1.1"));
            } else if (q.contains("node_load1")) {
                respond(ex, 200, vector("node-exporter:9100", "1.25"));
            } else if (q.contains("node_memory_MemTotal_bytes")) {
                respond(ex, 200, vector("node-exporter:9100", String.valueOf(16L * 1024 * 1024 * 1024)));
            } else if (q.contains("node_memory_MemAvailable_bytes")) {
                respond(ex, 200, vector("node-exporter:9100", String.valueOf(4L * 1024 * 1024 * 1024)));
            } else if (q.contains("node_boot_time_seconds")) {
                respond(ex, 200, vector("node-exporter:9100", "72000"));
            } else if (q.contains("node_filesystem_size_bytes")) {
                respond(ex, 200,
                        "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[{\"metric\":{\"instance\":\"node-exporter:9100\",\"mountpoint\":\"/\",\"fstype\":\"ext4\"},\"value\":[1700000000,\""
                                + (100L * 1024 * 1024 * 1024) + "\"]}]}}");
            } else if (q.contains("node_filesystem_avail_bytes")) {
                respond(ex, 200,
                        "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[{\"metric\":{\"instance\":\"node-exporter:9100\",\"mountpoint\":\"/\",\"fstype\":\"ext4\"},\"value\":[1700000000,\""
                                + (40L * 1024 * 1024 * 1024) + "\"]}]}}");
            } else if (q.contains("nginx_up")) {
                respond(ex, 200, vector("nginx-exporter:9113", "1"));
            } else if (q.contains("nginx_connections_active")) {
                respond(ex, 200, vector("nginx-exporter:9113", "42"));
            } else if (q.contains("nginx_http_requests_total")) {
                respond(ex, 200, vector("nginx-exporter:9113", "125.5"));
            } else if (q.contains("nginx_connections_accepted")) {
                respond(ex, 200, vector("nginx-exporter:9113", "10.5"));
            } else if (q.contains("nginx_connections_handled")) {
                respond(ex, 200, vector("nginx-exporter:9113", "10.0"));
            } else if (q.contains("promtail_files_active_total")) {
                respond(ex, 200, vector("promtail:9080", "12"));
            } else if (q.startsWith("up{")) {
                respond(ex, 200, vector("order-api:8080", "1"));
            } else {
                respond(ex, 200, "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[]}}");
            }
        });

        s.createContext("/loki/loki/api/v1/labels", ex -> respond(ex, 200,
                "{\"status\":\"success\",\"data\":[\"job\",\"service_name\"]}"));
        s.createContext("/loki/loki/api/v1/label/job/values", ex -> respond(ex, 200,
                "{\"status\":\"success\",\"data\":[\"nginx\",\"order-api\"]}"));
        s.createContext("/loki/loki/api/v1/query_range", ex -> {
            String q = decodeQueryParam(ex.getRequestURI().getRawQuery(), "query");
            if (q.contains("sort-test")) {
                respond(ex, 200, """
                        {"status":"success","data":{"resultType":"streams","result":[
                        {"stream":{"job":"sort-test"},"values":[
                        ["1700000000500000000","second-fractional"],
                        ["1700000000000000000","first-whole-second"]
                        ]}
                        ]}}""");
            } else {
                respond(ex, 200, """
                        {"status":"success","data":{"resultType":"streams","result":[
                        {"stream":{"job":"order-api","level":"ERROR"},"values":[["1700000000000000000","ERROR failed to process order traceId=abc123def456 with timeout after 5000ms"]]}
                        ]}}""");
            }
        });

        s.createContext("/tempo/api/v2/search/tag/service.name/values", ex -> respond(ex, 200,
                "{\"tagValues\":[{\"type\":\"string\",\"value\":\"order-api\"}]}"));
        s.createContext("/tempo/api/search", ex -> respond(ex, 200, """
                {"traces":[
                {"traceID":"abc123def456","rootServiceName":"order-api","rootTraceName":"POST /orders","startTimeUnixNano":"1700000000000000000","durationMs":340.5}
                ]}"""));
        s.createContext("/tempo/api/traces/abc123def456", ex -> respond(ex, 200, """
                {"batches":[
                {"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"order-api"}}]},
                 "scopeSpans":[{"spans":[
                 {"spanId":"span1","name":"POST /orders","kind":"SPAN_KIND_SERVER","startTimeUnixNano":"1700000000000000000","endTimeUnixNano":"1700000000340000000","status":{"code":"STATUS_CODE_OK"},"attributes":[{"key":"http.status_code","value":{"intValue":"200"}}]}
                 ]}]},
                {"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"payment-db"}}]},
                 "scopeSpans":[{"spans":[
                 {"spanId":"span2","parentSpanId":"span1","name":"SELECT orders","kind":"SPAN_KIND_CLIENT","startTimeUnixNano":"1700000000050000000","endTimeUnixNano":"1700000000300000000","status":{"code":"STATUS_CODE_ERROR","message":"deadlock"},"attributes":[]}
                 ]}]}
                ]}"""));

        s.createContext("/grafana/api/alertmanager/grafana/api/v2/alerts", ex -> respond(ex, 200, """
                [{"labels":{"alertname":"NginxDown","severity":"critical"},"annotations":{"summary":"Nginx unreachable"},"status":{"state":"active"},"startsAt":"2026-12-17T09:55:00Z"}]"""));
        s.createContext("/grafana/api/dashboards/uid/dash-uid-1", ex -> respond(ex, 200, """
                {"dashboard":{"title":"Nginx & Host Overview","tags":["infra"],"panels":[
                {"title":"Nginx RPS","type":"timeseries","datasource":{"uid":"prom"},"targets":[{"expr":"rate(nginx_http_requests_total[5m])"}]},
                {"title":"Row","type":"row","panels":[
                 {"title":"Host CPU","type":"gauge","datasource":{"uid":"prom"},"targets":[{"expr":"100 - avg(rate(node_cpu_seconds_total{mode='idle'}[5m])) * 100)"}]}
                ]}
                ]}}"""));
    }

    private static String vector(String instance, String value) {
        return "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[{\"metric\":{\"instance\":\""
                + instance + "\"},\"value\":[1700000000,\"" + value + "\"]}]}}";
    }

    private static String decodeQueryParam(String rawQuery, String key) {
        if (rawQuery == null) {
            return "";
        }
        for (String part : rawQuery.split("&")) {
            String[] kv = part.split("=", 2);
            if (kv.length == 2 && key.equals(kv[0])) {
                return URLDecoder.decode(kv[1], StandardCharsets.UTF_8);
            }
        }
        return "";
    }

    private static void respond(HttpExchange ex, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().put("Content-Type", List.of("application/json"));
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }
}