package jg.hs.mcp.config;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import jg.hs.mcp.util.TimeUtils;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpRequestDecorator;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Slf4j
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public class McpRequestLoggingWebFilter implements WebFilter {

    private static final int MAX_INSPECT_BYTES = 256 * 1024;

    private final ObjectMapper objectMapper;
    private final String mcpEndpoint;

    public McpRequestLoggingWebFilter(
            ObjectMapper objectMapper,
            @Value("${spring.ai.mcp.server.streamable-http.mcp-endpoint:/mcp}") String mcpEndpoint) {
        this.objectMapper = objectMapper;
        this.mcpEndpoint = normalizePath(StringUtils.hasText(mcpEndpoint) ? mcpEndpoint : "/mcp");
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        ServerHttpRequest request = exchange.getRequest();
        String path = normalizePath(request.getURI().getRawPath());
        if (!mcpEndpoint.equals(path)) {
            return chain.filter(exchange);
        }

        long startNanos = System.nanoTime();
        HttpMethod method = request.getMethod();
        if (!HttpMethod.POST.equals(method)) {
            String httpMethod = method != null ? method.name() : "UNKNOWN";
            return chain.filter(exchange)
                    .doOnSuccess(ignored -> log.info("MCP HTTP 요청 완료: http메서드={}, 세션ID={}, 상태={}, 소요시간={}ms",
                            httpMethod, resolveSessionId(exchange), statusCode(exchange.getResponse().getStatusCode()),
                            elapsedMs(startNanos)))
                    .doOnCancel(() -> log.info("MCP HTTP 연결 종료(취소): http메서드={}, 세션ID={}, 소요시간={}ms",
                            httpMethod, resolveSessionId(exchange), elapsedMs(startNanos)))
                    .doOnError(ex -> log.error("MCP HTTP 요청 오류: http메서드={}, 세션ID={}, 소요시간={}ms, 오류={}",
                            httpMethod, resolveSessionId(exchange), elapsedMs(startNanos), formatThrowable(ex)));
        }

        long contentLength = request.getHeaders().getContentLength();
        if (contentLength > MAX_INSPECT_BYTES) {
            return chain.filter(exchange)
                    .doOnSuccess(ignored -> log.info("MCP 요청 완료(대용량 본문 생략): 세션ID={}, 상태={}, 소요시간={}ms",
                            resolveSessionId(exchange), statusCode(exchange.getResponse().getStatusCode()),
                            elapsedMs(startNanos)))
                    .doOnCancel(() -> log.warn("MCP 요청 중단(대용량 본문 생략): 세션ID={}, 소요시간={}ms",
                            resolveSessionId(exchange), elapsedMs(startNanos)))
                    .doOnError(ex -> log.error("MCP 요청 오류(대용량 본문 생략): 세션ID={}, 소요시간={}ms, 오류={}",
                            resolveSessionId(exchange), elapsedMs(startNanos), formatThrowable(ex)));
        }

        return DataBufferUtils.join(request.getBody(), MAX_INSPECT_BYTES)
                .map(buffer -> {
                    try {
                        byte[] bytes = new byte[buffer.readableByteCount()];
                        buffer.read(bytes);
                        return bytes;
                    } finally {
                        DataBufferUtils.release(buffer);
                    }
                })
                .defaultIfEmpty(new byte[0])
                .flatMap(bytes -> {
                    RpcCallInfo info = parseRpcCall(bytes);
                    ServerHttpRequest decorated = new ServerHttpRequestDecorator(request) {
                        @Override
                        public Flux<DataBuffer> getBody() {
                            if (bytes.length == 0) {
                                return Flux.empty();
                            }
                            return Flux.defer(() -> Flux.just(exchange.getResponse().bufferFactory().wrap(bytes)));
                        }
                    };
                    return chain.filter(exchange.mutate().request(decorated).build())
                            .doOnSuccess(ignored -> logCompletion(info, exchange, startNanos))
                            .doOnCancel(() -> logCancel(info, exchange, startNanos))
                            .doOnError(ex -> logFailure(info, exchange, startNanos, ex));
                });
    }

    private void logCompletion(RpcCallInfo info, ServerWebExchange exchange, long startNanos) {
        long elapsedMs = elapsedMs(startNanos);
        int status = statusCode(exchange.getResponse().getStatusCode());
        String sessionId = resolveSessionId(exchange);

        if ("tools/call".equals(info.rpcMethod())) {
            if (status >= 400) {
                log.warn("MCP 도구 호출 실패: 도구={}, 인자={}, 세션ID={}, 상태={}, 소요시간={}ms",
                        info.targetName(), info.arguments(), sessionId, status, elapsedMs);
            } else {
                log.info("MCP 도구 호출 완료: 도구={}, 인자={}, 세션ID={}, 상태={}, 소요시간={}ms",
                        info.targetName(), info.arguments(), sessionId, status, elapsedMs);
            }
        } else if ("prompts/get".equals(info.rpcMethod())) {
            if (status >= 400) {
                log.warn("MCP 프롬프트 조회 실패: 프롬프트={}, 인자={}, 세션ID={}, 상태={}, 소요시간={}ms",
                        info.targetName(), info.arguments(), sessionId, status, elapsedMs);
            } else {
                log.info("MCP 프롬프트 조회 완료: 프롬프트={}, 인자={}, 세션ID={}, 상태={}, 소요시간={}ms",
                        info.targetName(), info.arguments(), sessionId, status, elapsedMs);
            }
        } else if (status >= 400) {
            log.warn("MCP 요청 실패: 메서드={}, 세션ID={}, 상태={}, 소요시간={}ms",
                    info.rpcMethod(), sessionId, status, elapsedMs);
        } else {
            log.info("MCP 요청 완료: 메서드={}, 세션ID={}, 상태={}, 소요시간={}ms",
                    info.rpcMethod(), sessionId, status, elapsedMs);
        }
    }

    private void logCancel(RpcCallInfo info, ServerWebExchange exchange, long startNanos) {
        long elapsedMs = elapsedMs(startNanos);
        String sessionId = resolveSessionId(exchange);

        if ("tools/call".equals(info.rpcMethod())) {
            log.warn("MCP 도구 호출 중단(클라이언트 연결 종료): 도구={}, 인자={}, 세션ID={}, 소요시간={}ms",
                    info.targetName(), info.arguments(), sessionId, elapsedMs);
        } else if ("prompts/get".equals(info.rpcMethod())) {
            log.warn("MCP 프롬프트 조회 중단(클라이언트 연결 종료): 프롬프트={}, 인자={}, 세션ID={}, 소요시간={}ms",
                    info.targetName(), info.arguments(), sessionId, elapsedMs);
        } else {
            log.warn("MCP 요청 중단(클라이언트 연결 종료): 메서드={}, 세션ID={}, 소요시간={}ms",
                    info.rpcMethod(), sessionId, elapsedMs);
        }
    }

    private void logFailure(RpcCallInfo info, ServerWebExchange exchange, long startNanos, Throwable ex) {
        long elapsedMs = elapsedMs(startNanos);
        String sessionId = resolveSessionId(exchange);
        String err = formatThrowable(ex);

        if ("tools/call".equals(info.rpcMethod())) {
            log.error("MCP 도구 호출 오류: 도구={}, 인자={}, 세션ID={}, 소요시간={}ms, 오류={}",
                    info.targetName(), info.arguments(), sessionId, elapsedMs, err);
        } else if ("prompts/get".equals(info.rpcMethod())) {
            log.error("MCP 프롬프트 조회 오류: 프롬프트={}, 인자={}, 세션ID={}, 소요시간={}ms, 오류={}",
                    info.targetName(), info.arguments(), sessionId, elapsedMs, err);
        } else {
            log.error("MCP 요청 오류: 메서드={}, 세션ID={}, 소요시간={}ms, 오류={}",
                    info.rpcMethod(), sessionId, elapsedMs, err);
        }
    }

    private RpcCallInfo parseRpcCall(byte[] bytes) {
        if (bytes.length == 0) {
            return new RpcCallInfo("빈 요청", null, null);
        }
        try {
            JsonNode root = objectMapper.readTree(new String(bytes, StandardCharsets.UTF_8));
            String rpcMethod = sanitize(root.path("method").asString("알 수 없음"), 80);
            JsonNode params = root.path("params");
            if ("tools/call".equals(rpcMethod) || "prompts/get".equals(rpcMethod)) {
                String name = sanitize(params.path("name").asString("알 수 없음"), 100);
                String args = formatArguments(params.path("arguments"));
                return new RpcCallInfo(rpcMethod, name, args);
            }
            return new RpcCallInfo(rpcMethod, null, null);
        } catch (Exception e) {
            return new RpcCallInfo("파싱불가", null, null);
        }
    }

    private String formatArguments(JsonNode argsNode) {
        if (argsNode == null || argsNode.isMissingNode() || argsNode.isNull()) {
            return "{}";
        }
        if (!argsNode.isObject()) {
            return sanitize(argsNode.toString(), 300);
        }
        Map<String, String> summary = new LinkedHashMap<>();
        for (Entry<String, JsonNode> entry : argsNode.properties()) {
            String key = sanitize(entry.getKey(), 60);
            String lower = entry.getKey().toLowerCase(Locale.ROOT);
            if (isSensitiveKey(lower)) {
                summary.put(key, "[마스킹됨]");
            } else {
                String val = entry.getValue().isValueNode()
                        ? entry.getValue().asString("")
                        : entry.getValue().toString();
                summary.put(key, sanitize(val, 120));
            }
        }
        return sanitize(summary.toString(), 300);
    }

    private boolean isSensitiveKey(String lowerKey) {
        return lowerKey.contains("token")
                || lowerKey.contains("secret")
                || lowerKey.contains("password")
                || lowerKey.contains("passwd")
                || lowerKey.contains("api_key")
                || lowerKey.contains("apikey");
    }

    private String resolveSessionId(ServerWebExchange exchange) {
        String id = exchange.getRequest().getHeaders().getFirst("mcp-session-id");
        if (!StringUtils.hasText(id)) {
            id = exchange.getResponse().getHeaders().getFirst("mcp-session-id");
        }
        return StringUtils.hasText(id) ? sanitize(id, 64) : "없음";
    }

    private int statusCode(HttpStatusCode status) {
        return status != null ? status.value() : 0;
    }

    private long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000L;
    }

    private String formatThrowable(Throwable ex) {
        return ex.getClass().getSimpleName()
                + (StringUtils.hasText(ex.getMessage()) ? ": " + sanitize(ex.getMessage(), 200) : "");
    }

    private String normalizePath(String rawPath) {
        if (!StringUtils.hasText(rawPath)) {
            return "/";
        }
        String p = rawPath.trim();
        if (!p.startsWith("/")) {
            p = "/" + p;
        }
        while (p.length() > 1 && p.endsWith("/")) {
            p = p.substring(0, p.length() - 1);
        }
        return p;
    }

    private String sanitize(String value, int maxLen) {
        if (!StringUtils.hasText(value)) {
            return "";
        }
        String cleaned = value.replaceAll("[\\r\\n\\t]+", " ").trim();
        return TimeUtils.truncate(cleaned, maxLen);
    }

    private record RpcCallInfo(String rpcMethod, String targetName, String arguments) {
    }
}
