package jg.hs.mcp.config;

import java.time.Duration;
import org.springframework.ai.mcp.customizer.McpServerCustomizer;
import org.springframework.ai.mcp.server.webflux.transport.WebFluxStreamableServerTransportProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class McpSessionConfig {

    @Bean
    public McpServerCustomizer<WebFluxStreamableServerTransportProvider.Builder> mcpServerCustomizer(
            MonitoringProperties properties
    ) {
        Duration idleTimeout = properties.getSession() != null ? properties.getSession().getIdleTimeout() : null;
        return builder -> {
            if (idleTimeout != null && !idleTimeout.isZero() && !idleTimeout.isNegative()) {
                builder.sessionIdleTimeout(idleTimeout);
            }
        };
    }
}
