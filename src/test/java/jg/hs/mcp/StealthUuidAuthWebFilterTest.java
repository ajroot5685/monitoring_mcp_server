package jg.hs.mcp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.net.InetSocketAddress;
import java.util.concurrent.atomic.AtomicBoolean;
import jg.hs.mcp.config.MonitoringProperties;
import jg.hs.mcp.config.StealthUuidAuthWebFilter;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;

class StealthUuidAuthWebFilterTest {

    @Test
    void rejectsInvalidUuidConfigurationAtStartup() {
        MonitoringProperties props = new MonitoringProperties();
        props.getAuth().setEnabled(true);
        props.getAuth().setToken("not-a-uuid");

        assertThatThrownBy(() -> new StealthUuidAuthWebFilter(props))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("valid UUID");
    }

    @Test
    void failsClosedWhenTokenIsEmpty() {
        MonitoringProperties props = new MonitoringProperties();
        props.getAuth().setEnabled(true);
        props.getAuth().setToken("");

        StealthUuidAuthWebFilter filter = new StealthUuidAuthWebFilter(props);
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/mcp").header("X-Auth-Token", "550e8400-e29b-41d4-a716-446655440000"));
        AtomicBoolean called = new AtomicBoolean(false);

        filter.filter(exchange, ex -> {
            called.set(true);
            return Mono.empty();
        }).block();

        assertThat(called.get()).isFalse();
        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void acceptsValidUuidCaseInsensitivelyAndRejectsDuplicateHeaders() {
        MonitoringProperties props = new MonitoringProperties();
        props.getAuth().setEnabled(true);
        props.getAuth().setHeaderName("X-Custom-Key");
        props.getAuth().setToken("550e8400-e29b-41d4-a716-446655440000");

        StealthUuidAuthWebFilter filter = new StealthUuidAuthWebFilter(props);

        MockServerWebExchange validExchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/mcp").header("X-Custom-Key", "550E8400-E29B-41D4-A716-446655440000"));
        AtomicBoolean calledValid = new AtomicBoolean(false);
        filter.filter(validExchange, ex -> {
            calledValid.set(true);
            return Mono.empty();
        }).block();
        assertThat(calledValid.get()).isTrue();

        MockServerWebExchange dupExchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/mcp")
                        .header("X-Custom-Key", "550e8400-e29b-41d4-a716-446655440000", "other"));
        AtomicBoolean calledDup = new AtomicBoolean(false);
        filter.filter(dupExchange, ex -> {
            calledDup.set(true);
            return Mono.empty();
        }).block();
        assertThat(calledDup.get()).isFalse();
        assertThat(dupExchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void passesThroughWhenAuthDisabled() {
        MonitoringProperties props = new MonitoringProperties();
        props.getAuth().setEnabled(false);

        StealthUuidAuthWebFilter filter = new StealthUuidAuthWebFilter(props);
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.post("/mcp"));
        AtomicBoolean called = new AtomicBoolean(false);

        filter.filter(exchange, ex -> {
            called.set(true);
            return Mono.empty();
        }).block();

        assertThat(called.get()).isTrue();
    }

    @Test
    void logsDetailedClientInfoAndRedactsSensitiveHeadersOnAuthFailure() {
        MonitoringProperties props = new MonitoringProperties();
        props.getAuth().setEnabled(true);
        props.getAuth().setHeaderName("X-Auth-Token");
        props.getAuth().setToken("550e8400-e29b-41d4-a716-446655440000");

        Logger logger = (Logger) LoggerFactory.getLogger(StealthUuidAuthWebFilter.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);

        try {
            StealthUuidAuthWebFilter filter = new StealthUuidAuthWebFilter(props);
            MockServerWebExchange exchange = MockServerWebExchange.from(
                    MockServerHttpRequest.post("/mcp?foo=bar&token=query-secret-123&api_key=leakme")
                            .remoteAddress(new InetSocketAddress("172.20.0.1", 54321))
                            .header("X-Forwarded-For", "203.0.113.42", "198.51.100.7")
                            .header("X-Real-IP", "203.0.113.42")
                            .header("X-Forwarded-Proto", "https")
                            .header(HttpHeaders.HOST, "mcp.example.com")
                            .header(HttpHeaders.USER_AGENT, "BadScanner/1.0\r\nFAKE_LOG_LINE")
                            .header(HttpHeaders.ORIGIN, "https://evil.example")
                            .header(HttpHeaders.REFERER, "https://evil.example/probe")
                            .header("X-Auth-Token", "wrong-secret-uuid-value")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer super-secret-jwt")
                            .header(HttpHeaders.COOKIE, "session=topsecret"));

            filter.filter(exchange, ex -> Mono.empty()).block();

            assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
            assertThat(appender.list).hasSize(1);
            ILoggingEvent event = appender.list.get(0);
            assertThat(event.getLevel()).isEqualTo(Level.WARN);
            String msg = event.getFormattedMessage();
            assertThat(msg)
                    .contains("인증 실패 요청 차단:")
                    .contains("사유=토큰 불일치")
                    .contains("클라이언트IP=203.0.113.42")
                    .contains("원격주소=172.20.0.1:54321")
                    .contains("xForwardedFor=203.0.113.42, 198.51.100.7")
                    .contains("xRealIp=203.0.113.42")
                    .contains("메서드=POST")
                    .contains("스킴=https")
                    .contains("호스트=mcp.example.com")
                    .contains("경로=/mcp")
                    .contains("쿼리=foo=bar&token=[마스킹됨]&api_key=[마스킹됨]")
                    .contains("userAgent=BadScanner/1.0 FAKE_LOG_LINE")
                    .contains("origin=https://evil.example")
                    .contains("referer=https://evil.example/probe")
                    .contains("[마스킹됨(")
                    .doesNotContain("\r")
                    .doesNotContain("\n")
                    .doesNotContain("wrong-secret-uuid-value")
                    .doesNotContain("super-secret-jwt")
                    .doesNotContain("session=topsecret")
                    .doesNotContain("query-secret-123")
                    .doesNotContain("leakme");
        } finally {
            logger.detachAppender(appender);
        }
    }
}