package jg.hs.mcp;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import jg.hs.mcp.config.McpRequestLoggingWebFilter;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.ai.mcp.server.webflux.transport.WebFluxStreamableServerTransportProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "monitoring.auth.enabled=true",
                "monitoring.auth.header-name=X-Auth-Token",
                "monitoring.auth.token=550e8400-e29b-41d4-a716-446655440000"
        })
class McpApplicationTests {

    private static final String AUTH_HEADER = "X-Auth-Token";
    private static final String VALID_UUID = "550e8400-e29b-41d4-a716-446655440000";

    @LocalServerPort
    private int port;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private WebFluxStreamableServerTransportProvider transportProvider;

    @Test
    void sessionIdleTimeoutIsConfiguredToEvictIdleSessions() {
        assertThat(ReflectionTestUtils.getField(transportProvider, "sessionIdleTimeout"))
                .isEqualTo(Duration.ofMinutes(30));
        assertThat(ReflectionTestUtils.getField(transportProvider, "idleSessionScheduler"))
                .isNotNull();
    }

    @Test
    void unauthorizedRequestsAreStealthilyRejectedWithoutFingerprints() {
        WebClient client = WebClient.builder()
                .baseUrl("http://localhost:" + port)
                .build();

        ResponseEntity<String> missingHeaderMcp = exchangeRaw(client, "/mcp", null);
        ResponseEntity<String> wrongUuidMcp = exchangeRaw(client, "/mcp", "11111111-1111-1111-1111-111111111111");
        ResponseEntity<String> randomPath = exchangeRaw(client, "/does-not-exist", null);

        for (ResponseEntity<String> resp : List.of(missingHeaderMcp, wrongUuidMcp, randomPath)) {
            assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
            assertThat(resp.getBody()).isNullOrEmpty();
            assertThat(resp.getHeaders().containsHeader("WWW-Authenticate")).isFalse();
            assertThat(resp.getHeaders().containsHeader("mcp-session-id")).isFalse();
            assertThat(resp.getHeaders().containsHeader("Server")).isFalse();
            assertThat(resp.getHeaders().containsHeader("Content-Type")).isFalse();
        }

        assertThat(missingHeaderMcp.getHeaders()).isEqualTo(randomPath.getHeaders());
        assertThat(wrongUuidMcp.getHeaders()).isEqualTo(randomPath.getHeaders());
    }

    @Test
    void authorizedUuidHeaderCanUseStreamableHttpEndpoint() {
        Logger mcpLogger = (Logger) LoggerFactory.getLogger(McpRequestLoggingWebFilter.class);
        ListAppender<ILoggingEvent> logAppender = new ListAppender<>();
        logAppender.start();
        mcpLogger.addAppender(logAppender);

        try {
            WebClient client = WebClient.builder()
                    .baseUrl("http://localhost:" + port)
                    .build();

            Map<String, Object> initPayload = Map.of(
                    "jsonrpc", "2.0",
                    "id", 1,
                    "method", "initialize",
                    "params", Map.of(
                            "protocolVersion", "2025-03-26",
                            "capabilities", Map.of(),
                            "clientInfo", Map.of("name", "test-client", "version", "1.0.0")));

            var initResp = client.post()
                    .uri("/mcp")
                    .header(AUTH_HEADER, VALID_UUID)
                    .contentType(MediaType.APPLICATION_JSON)
                    .accept(MediaType.APPLICATION_JSON, MediaType.TEXT_EVENT_STREAM)
                    .bodyValue(initPayload)
                    .retrieve()
                    .toEntity(String.class)
                    .block();

            assertThat(initResp).isNotNull();
            assertThat(initResp.getStatusCode().is2xxSuccessful()).isTrue();
            String sessionId = initResp.getHeaders().getFirst("mcp-session-id");

            String toolsBody = postMcp(client, sessionId, Map.of(
                    "jsonrpc", "2.0",
                    "id", 2,
                    "method", "tools/list",
                    "params", Map.of()));
            JsonNode toolsJson = extractJsonRpcPayload(toolsBody);
            JsonNode tools = toolsJson.path("result").path("tools");
            assertThat(tools.isArray()).isTrue();
            assertThat(tools.size()).isGreaterThanOrEqualTo(20);

            String toolNames = tools.toString();
            assertThat(toolNames).contains(
                    "get_monitoring_stack_health",
                    "list_scrape_targets",
                    "discover_observability_inventory",
                    "get_host_overview",
                    "get_nginx_overview",
                    "get_application_status",
                    "investigate_trace",
                    "get_promtail_status",
                    "prometheus_query",
                    "prometheus_query_range",
                    "loki_query_logs",
                    "tempo_search_traces",
                    "grafana_get_dashboard_queries");

            String promptsBody = postMcp(client, sessionId, Map.of(
                    "jsonrpc", "2.0",
                    "id", 3,
                    "method", "prompts/list",
                    "params", Map.of()));
            JsonNode promptsJson = extractJsonRpcPayload(promptsBody);
            JsonNode prompts = promptsJson.path("result").path("prompts");
            assertThat(prompts.isArray()).isTrue();
            assertThat(prompts.size()).isEqualTo(3);

            String callBody = postMcp(client, sessionId, Map.of(
                    "jsonrpc", "2.0",
                    "id", 4,
                    "method", "tools/call",
                    "params", Map.of("name", "get_monitoring_stack_health", "arguments", Map.of())));
            JsonNode callJson = extractJsonRpcPayload(callBody);
            assertThat(callJson.path("result").path("isError").asBoolean(false)).isFalse();
            assertThat(callJson.path("result").path("content").toString()).contains("prometheus", "loki", "tempo",
                    "grafana", "promtail");

            List<String> loggedMessages = logAppender.list.stream()
                    .map(ILoggingEvent::getFormattedMessage)
                    .toList();
            assertThat(loggedMessages).anyMatch(m -> m.contains("MCP 요청 완료: 메서드=initialize"));
            assertThat(loggedMessages).anyMatch(m -> m.contains("MCP 요청 완료: 메서드=tools/list"));
            assertThat(loggedMessages).anyMatch(m -> m.contains("MCP 도구 호출 완료: 도구=get_monitoring_stack_health"));
        } finally {
            mcpLogger.detachAppender(logAppender);
        }
    }

    private ResponseEntity<String> exchangeRaw(WebClient client, String path, String tokenHeader) {
        var req = client.post()
                .uri(path)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}");
        if (tokenHeader != null) {
            req.header(AUTH_HEADER, tokenHeader);
        }
        return req.exchangeToMono(resp -> resp.bodyToMono(String.class)
                        .defaultIfEmpty("")
                        .map(body -> ResponseEntity.status(resp.statusCode())
                                .headers(resp.headers().asHttpHeaders())
                                .body(body.isEmpty() ? null : body)))
                .onErrorResume(ex -> Mono.error(ex))
                .block();
    }

    private String postMcp(WebClient client, String sessionId, Map<String, Object> body) {
        var req = client.post()
                .uri("/mcp")
                .header(AUTH_HEADER, VALID_UUID)
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.APPLICATION_JSON, MediaType.TEXT_EVENT_STREAM);
        if (sessionId != null) {
            req.header("mcp-session-id", sessionId);
        }
        return req.bodyValue(body)
                .retrieve()
                .bodyToMono(String.class)
                .block();
    }

    private JsonNode extractJsonRpcPayload(String rawBody) {
        assertThat(rawBody).isNotBlank();
        String trimmed = rawBody.trim();
        if (trimmed.startsWith("{")) {
            return objectMapper.readTree(trimmed);
        }
        for (String line : trimmed.split("\\R")) {
            if (line.startsWith("data:")) {
                String data = line.substring("data:".length()).trim();
                if (data.startsWith("{")) {
                    return objectMapper.readTree(data);
                }
            }
        }
        throw new AssertionError("Could not parse JSON-RPC payload from: " + rawBody);
    }
}
