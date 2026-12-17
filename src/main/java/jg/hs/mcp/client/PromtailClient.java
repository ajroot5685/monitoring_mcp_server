package jg.hs.mcp.client;

import jg.hs.mcp.config.MonitoringProperties;
import jg.hs.mcp.model.DiagnosticModels;
import jg.hs.mcp.util.TimeUtils;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

@Component
public class PromtailClient {

    private final WebClient webClient;
    private final MonitoringProperties properties;

    public PromtailClient(
            @Qualifier("promtailWebClient") WebClient webClient,
            MonitoringProperties properties) {
        this.webClient = webClient;
        this.properties = properties;
    }

    public Mono<DiagnosticModels.ComponentHealth> checkHealth() {
        return ClientSupport.checkHealth(webClient, properties.getPromtail(), "promtail", "/ready");
    }

    public Mono<String> getTargetsSummary() {
        if (!properties.getPromtail().isEnabled()) {
            return Mono.just("Promtail is disabled");
        }
        return webClient.get()
                .uri("/targets")
                .retrieve()
                .bodyToMono(String.class)
                .map(this::cleanTargetsBody)
                .onErrorResume(ex -> Mono.just("Unavailable: " + ClientSupport.formatError(ex)));
    }

    private String cleanTargetsBody(String body) {
        if (body == null || body.isBlank()) {
            return "No targets reported";
        }
        String stripped = body
                .replaceAll("(?is)<style.*?</style>", " ")
                .replaceAll("(?is)<script.*?</script>", " ")
                .replaceAll("<[^>]+>", " ")
                .replaceAll("[ \\t\\x0B\\f\\r]+", " ")
                .replaceAll("\\n\\s*\\n+", "\n")
                .trim();
        return TimeUtils.truncate(stripped, 2000);
    }
}
