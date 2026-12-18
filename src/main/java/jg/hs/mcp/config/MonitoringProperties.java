package jg.hs.mcp.config;

import java.time.Duration;
import lombok.Data;
import lombok.ToString;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Data
@ConfigurationProperties(prefix = "monitoring")
public class MonitoringProperties {

    private EndpointConfig prometheus = EndpointConfig.of("http://prometheus:9090", Duration.ofSeconds(15));
    private EndpointConfig loki = EndpointConfig.of("http://loki:3100", Duration.ofSeconds(15));
    private EndpointConfig tempo = EndpointConfig.of("http://tempo:3200", Duration.ofSeconds(15));
    private EndpointConfig grafana = EndpointConfig.of("http://grafana:3000", Duration.ofSeconds(15));
    private EndpointConfig promtail = EndpointConfig.of("http://promtail:9080", Duration.ofSeconds(10));

    private Limits limits = new Limits();

    private Auth auth = new Auth();

    private Session session = new Session();

    @Data
    public static class Auth {
        private boolean enabled = true;
        private String headerName = "X-Auth-Token";
        @ToString.Exclude
        private String token = "";
    }

    @Data
    public static class Session {
        private Duration idleTimeout = Duration.ofMinutes(30);
    }

    @Data
    public static class EndpointConfig {
        private String url;
        private boolean enabled = true;
        private Duration timeout = Duration.ofSeconds(15);
        @ToString.Exclude
        private String bearerToken;

        public static EndpointConfig of(String url, Duration timeout) {
            EndpointConfig config = new EndpointConfig();
            config.setUrl(url);
            config.setTimeout(timeout);
            return config;
        }
    }

    @Data
    public static class Limits {
        private int maxLogLines = 100;
        private int maxLogLineLength = 500;
        private int maxSeries = 50;
        private int maxSamplePointsPerSeries = 30;
        private int maxSpansPerTrace = 100;
        private int maxSearchResults = 20;
        private int maxCodecMemoryMb = 16;
        private String defaultLookback = "15m";
    }
}
