package jg.hs.mcp.config;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.UUID;
import jg.hs.mcp.config.MonitoringProperties.Auth;
import jg.hs.mcp.util.TimeUtils;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

@Slf4j
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class StealthUuidAuthWebFilter implements WebFilter {

    private static final Set<String> SENSITIVE_HEADERS = Set.of(
            "authorization",
            "proxy-authorization",
            "cookie",
            "set-cookie",
            "x-api-key"
    );

    private final boolean enabled;
    private final String headerName;
    private final String headerNameLower;
    private final byte[] expectedTokenBytes;

    public StealthUuidAuthWebFilter(MonitoringProperties properties) {
        Auth auth = properties.getAuth();
        this.enabled = auth.isEnabled();
        this.headerName = StringUtils.hasText(auth.getHeaderName()) ? auth.getHeaderName().trim() : "X-Auth-Token";
        this.headerNameLower = this.headerName.toLowerCase(Locale.ROOT);

        if (!this.enabled) {
            this.expectedTokenBytes = null;
            return;
        }

        String configured = auth.getToken() != null ? auth.getToken().trim() : "";
        if (!StringUtils.hasText(configured)) {
            log.warn("MCP 인증이 활성화되어 있으나 monitoring.auth.token (MCP_AUTH_TOKEN)이 비어 있습니다. 모든 요청이 차단됩니다.");
            this.expectedTokenBytes = null;
            return;
        }

        try {
            UUID parsed = UUID.fromString(configured);
            this.expectedTokenBytes = parsed.toString().getBytes(StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(
                    "monitoring.auth.token (MCP_AUTH_TOKEN) must be a valid UUID when monitoring.auth.enabled=true", e);
        }
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        if (!enabled) {
            return chain.filter(exchange);
        }
        if (expectedTokenBytes == null) {
            return stealthReject(exchange, "서버 토큰 미설정");
        }

        List<String> values = exchange.getRequest().getHeaders().get(headerName);
        if (values == null || values.isEmpty()) {
            return stealthReject(exchange, "인증 헤더 누락");
        }
        if (values.size() != 1) {
            return stealthReject(exchange, "인증 헤더 중복(개수=" + values.size() + ")");
        }
        if (!StringUtils.hasText(values.get(0))) {
            return stealthReject(exchange, "인증 헤더 값 비어있음");
        }

        String normalized = values.get(0).trim().toLowerCase(Locale.ROOT);
        byte[] providedBytes = normalized.getBytes(StandardCharsets.UTF_8);
        if (!MessageDigest.isEqual(expectedTokenBytes, providedBytes)) {
            return stealthReject(exchange, "토큰 불일치");
        }

        return chain.filter(exchange);
    }

    private Mono<Void> stealthReject(ServerWebExchange exchange, String reason) {
        logUnauthorizedRequest(exchange.getRequest(), reason);
        exchange.getResponse().setStatusCode(HttpStatus.NOT_FOUND);
        return exchange.getResponse().setComplete();
    }

    private void logUnauthorizedRequest(ServerHttpRequest request, String reason) {
        HttpHeaders headers = request.getHeaders();
        String remoteAddress = formatRemoteAddress(request.getRemoteAddress());
        String xForwardedFor = joinHeaderValues(headers, "X-Forwarded-For", 200);
        String xRealIp = sanitize(headers.getFirst("X-Real-IP"), 100);
        String forwarded = joinHeaderValues(headers, "Forwarded", 200);
        String clientIp = resolveClientIp(xForwardedFor, xRealIp, request.getRemoteAddress());

        String method = request.getMethod() != null ? request.getMethod().name() : "UNKNOWN";
        String path = sanitize(request.getURI().getRawPath(), 300);
        String query = sanitizeQuery(request.getURI().getRawQuery());
        String host = sanitize(headers.getFirst(HttpHeaders.HOST), 150);
        String proto = sanitize(headers.getFirst("X-Forwarded-Proto"), 32);
        String scheme = proto != null ? proto : sanitize(request.getURI().getScheme(), 32);
        String userAgent = sanitize(headers.getFirst(HttpHeaders.USER_AGENT), 300);
        String origin = sanitize(headers.getFirst(HttpHeaders.ORIGIN), 200);
        String referer = sanitize(headers.getFirst(HttpHeaders.REFERER), 200);
        String contentType = sanitize(headers.getFirst(HttpHeaders.CONTENT_TYPE), 120);
        String contentLength = sanitize(headers.getFirst(HttpHeaders.CONTENT_LENGTH), 32);
        String accept = sanitize(headers.getFirst(HttpHeaders.ACCEPT), 200);
        Map<String, String> sanitizedHeaders = sanitizeAllHeaders(headers);

        log.warn("인증 실패 요청 차단: 사유={}, 요청ID={}, 클라이언트IP={}, 원격주소={}, "
                        + "xForwardedFor={}, xRealIp={}, forwarded={}, 메서드={}, 스킴={}, 호스트={}, 경로={}, 쿼리={}, "
                        + "userAgent={}, origin={}, referer={}, contentType={}, contentLength={}, accept={}, 헤더={}",
                reason,
                sanitize(request.getId(), 64),
                clientIp,
                remoteAddress,
                xForwardedFor,
                xRealIp,
                forwarded,
                method,
                scheme,
                host,
                path,
                query,
                userAgent,
                origin,
                referer,
                contentType,
                contentLength,
                accept,
                sanitizedHeaders);
    }

    private String resolveClientIp(String xForwardedFor, String xRealIp, InetSocketAddress remoteAddress) {
        if (StringUtils.hasText(xForwardedFor)) {
            int comma = xForwardedFor.indexOf(',');
            String first = comma >= 0 ? xForwardedFor.substring(0, comma).trim() : xForwardedFor.trim();
            if (StringUtils.hasText(first)) {
                return first;
            }
        }
        if (StringUtils.hasText(xRealIp)) {
            return xRealIp;
        }
        if (remoteAddress != null) {
            return remoteAddress.getAddress() != null
                    ? remoteAddress.getAddress().getHostAddress()
                    : sanitize(remoteAddress.getHostString(), 100);
        }
        return "알 수 없음";
    }

    private String formatRemoteAddress(InetSocketAddress remoteAddress) {
        if (remoteAddress == null) {
            return "알 수 없음";
        }
        String host = remoteAddress.getAddress() != null
                ? remoteAddress.getAddress().getHostAddress()
                : remoteAddress.getHostString();
        return sanitize(host, 100) + ":" + remoteAddress.getPort();
    }

    private Map<String, String> sanitizeAllHeaders(HttpHeaders headers) {
        Map<String, String> result = new LinkedHashMap<>();
        int count = 0;
        for (Entry<String, List<String>> entry : headers.headerSet()) {
            if (count >= 30) {
                result.put("...", "+" + (headers.size() - count) + "개 추가 헤더");
                break;
            }
            String name = sanitize(entry.getKey(), 80);
            String lower = entry.getKey().toLowerCase(Locale.ROOT);
            List<String> values = entry.getValue();
            if (isSensitiveHeader(lower)) {
                int totalLen = values.stream().mapToInt(v -> v != null ? v.length() : 0).sum();
                result.put(name, "[마스킹됨(개수=" + values.size() + ",길이=" + totalLen + ")]");
            } else {
                String joined = String.join(", ", values);
                result.put(name, sanitize(joined, 200));
            }
            count++;
        }
        return result;
    }

    private boolean isSensitiveHeader(String lowerHeaderName) {
        return lowerHeaderName.equals(headerNameLower)
                || SENSITIVE_HEADERS.contains(lowerHeaderName)
                || lowerHeaderName.contains("token")
                || lowerHeaderName.contains("secret")
                || lowerHeaderName.contains("password");
    }

    private String joinHeaderValues(HttpHeaders headers, String name, int maxLen) {
        List<String> values = headers.get(name);
        if (values == null || values.isEmpty()) {
            return null;
        }
        return sanitize(String.join(", ", values), maxLen);
    }

    private String sanitizeQuery(String rawQuery) {
        if (!StringUtils.hasText(rawQuery)) {
            return null;
        }
        String[] parts = rawQuery.split("&");
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < parts.length; i++) {
            if (i > 0) {
                sb.append("&");
            }
            String part = parts[i];
            int eq = part.indexOf('=');
            if (eq > 0) {
                String key = part.substring(0, eq);
                String lowerKey = key.toLowerCase(Locale.ROOT);
                if (isSensitiveKey(lowerKey)) {
                    sb.append(key).append("=[마스킹됨]");
                    continue;
                }
            }
            sb.append(part);
        }
        return sanitize(sb.toString(), 300);
    }

    private boolean isSensitiveKey(String lowerKey) {
        return lowerKey.contains("token")
                || lowerKey.contains("secret")
                || lowerKey.contains("password")
                || lowerKey.contains("passwd")
                || lowerKey.contains("api_key")
                || lowerKey.contains("apikey")
                || lowerKey.equals("key")
                || lowerKey.equals("auth");
    }

    private String sanitize(String value, int maxLen) {
        if (!StringUtils.hasText(value)) {
            return null;
        }
        String cleaned = value.replaceAll("[\\r\\n\\t]+", " ").trim();
        return TimeUtils.truncate(cleaned, maxLen);
    }
}
