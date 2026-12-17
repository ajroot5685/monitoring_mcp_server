package jg.hs.mcp.config;

import io.netty.channel.ChannelOption;
import java.time.Duration;
import jg.hs.mcp.config.MonitoringProperties.EndpointConfig;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.util.StringUtils;
import org.springframework.web.reactive.function.client.ExchangeStrategies;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClient.Builder;
import reactor.netty.http.client.HttpClient;

@Configuration
public class WebClientConfig {

    @Bean
    @Qualifier("prometheusWebClient")
    public WebClient prometheusWebClient(MonitoringProperties props) {
        return createClient(WebClient.builder(), props.getPrometheus(), props.getLimits().getMaxCodecMemoryMb());
    }

    @Bean
    @Qualifier("lokiWebClient")
    public WebClient lokiWebClient(MonitoringProperties props) {
        return createClient(WebClient.builder(), props.getLoki(), props.getLimits().getMaxCodecMemoryMb());
    }

    @Bean
    @Qualifier("tempoWebClient")
    public WebClient tempoWebClient(MonitoringProperties props) {
        return createClient(WebClient.builder(), props.getTempo(), props.getLimits().getMaxCodecMemoryMb());
    }

    @Bean
    @Qualifier("grafanaWebClient")
    public WebClient grafanaWebClient(MonitoringProperties props) {
        return createClient(WebClient.builder(), props.getGrafana(), props.getLimits().getMaxCodecMemoryMb());
    }

    @Bean
    @Qualifier("promtailWebClient")
    public WebClient promtailWebClient(MonitoringProperties props) {
        return createClient(WebClient.builder(), props.getPromtail(), props.getLimits().getMaxCodecMemoryMb());
    }

    public static WebClient createClient(
            Builder baseBuilder,
            EndpointConfig config,
            int maxCodecMemoryMb) {
        Duration timeout = config.getTimeout() != null ? config.getTimeout() : Duration.ofSeconds(15);
        int connectTimeoutMs = (int) Math.min(timeout.toMillis(), 5000);

        HttpClient httpClient = HttpClient.create()
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, connectTimeoutMs)
                .responseTimeout(timeout)
                .followRedirect(true);

        int maxBytes = Math.max(1, maxCodecMemoryMb) * 1024 * 1024;
        ExchangeStrategies strategies = ExchangeStrategies.builder()
                .codecs(c -> c.defaultCodecs().maxInMemorySize(maxBytes))
                .build();

        return baseBuilder.clone()
                .baseUrl(trimTrailingSlash(config.getUrl()))
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .exchangeStrategies(strategies)
                .build();
    }

    private static String trimTrailingSlash(String url) {
        if (!StringUtils.hasText(url)) {
            return "";
        }
        String trimmed = url.trim();
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed;
    }
}
