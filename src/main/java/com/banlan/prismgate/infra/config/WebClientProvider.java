package com.banlan.prismgate.infra.config;

import com.banlan.prismgate.gateway.resilience.SettingService;
import io.netty.channel.ChannelOption;
import jakarta.annotation.PreDestroy;
import org.springframework.http.client.reactive.ClientHttpConnector;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;
import reactor.netty.resources.ConnectionProvider;
import reactor.netty.transport.ProxyProvider;

import java.net.URI;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 持有“当前生效”的 WebClient / 连接器（含代理配置），供 {@link WebClientConfig#webClient()} 委托转发。
 *
 * <p>代理来源（由「系统设置」 proxy_mode 决定）：
 * <ul>
 *   <li>none：不使用代理（直连）</li>
 *   <li>system：读取 HTTPS_PROXY / HTTP_PROXY 等环境变量与 https.proxyHost / http.proxyHost JVM 属性</li>
 *   <li>custom：使用 proxy_url 中用户填写的代理地址（如 http://127.0.0.1:7890）</li>
 * </ul>
 *
 * <p>设置页改完代理后由 AdminService 调用 {@link #refresh()} 重建，无需重启。
 */
@Component
public class WebClientProvider {

    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration RESPONSE_TIMEOUT = Duration.ofMinutes(5);
    static final int DEFAULT_SHORT_MAX_CONNECTIONS = 20;
    static final int DEFAULT_SHORT_PENDING_ACQUIRE_MAX_COUNT = 30;
    static final int DEFAULT_STREAM_MAX_CONNECTIONS = 10;
    static final int DEFAULT_STREAM_PENDING_ACQUIRE_MAX_COUNT = 20;

    private final SettingService settingService;
    private final ConnectionProvider connectionProvider = createConnectionProvider(
            "upstream", DEFAULT_SHORT_MAX_CONNECTIONS, DEFAULT_SHORT_PENDING_ACQUIRE_MAX_COUNT);
    private final ConnectionProvider streamConnectionProvider = createConnectionProvider(
            "upstream-stream", DEFAULT_STREAM_MAX_CONNECTIONS, DEFAULT_STREAM_PENDING_ACQUIRE_MAX_COUNT);
    private final AtomicReference<ClientHttpConnector> connectorRef = new AtomicReference<>();
    private final AtomicReference<ClientHttpConnector> streamConnectorRef = new AtomicReference<>();
    private final AtomicReference<WebClient> webClientRef = new AtomicReference<>();
    private final AtomicReference<WebClient> streamWebClientRef = new AtomicReference<>();

    public WebClientProvider(SettingService settingService) {
        this.settingService = settingService;
        rebuild();
    }

    /** 当前生效的短请求 WebClient（含最新代理配置）。 */
    public WebClient get() {
        return webClientRef.get();
    }

    /** 当前生效的短请求连接器（含最新代理配置），供 WebClientConfig 委托转发。 */
    public ClientHttpConnector getConnector() {
        return connectorRef.get();
    }

    /** 当前生效的流式 WebClient（含最新代理配置）。 */
    public WebClient getStream() {
        return streamWebClientRef.get();
    }

    /** 当前生效的流式连接器（含最新代理配置）。 */
    public ClientHttpConnector getStreamConnector() {
        return streamConnectorRef.get();
    }

    /** 设置变更后重建，使代理立即生效。 */
    public synchronized void refresh() {
        rebuild();
    }

    @PreDestroy
    public void dispose() {
        connectionProvider.dispose();
        streamConnectionProvider.dispose();
    }

    /** 当前是否启用了代理（供 SSRF 校验跳过内网 IP 段判断）。 */
    public boolean isProxyEnabled() {
        return resolveProxy() != null;
    }

    private void rebuild() {
        ReactorClientHttpConnector connector = buildConnector(connectionProvider);
        ReactorClientHttpConnector streamConnector = buildConnector(streamConnectionProvider);
        connectorRef.set(connector);
        streamConnectorRef.set(streamConnector);
        webClientRef.set(buildWebClient(connector));
        streamWebClientRef.set(buildWebClient(streamConnector));
    }

    private ReactorClientHttpConnector buildConnector(ConnectionProvider provider) {
        HttpClient httpClient = HttpClient.create(provider)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) CONNECT_TIMEOUT.toMillis())
                .responseTimeout(RESPONSE_TIMEOUT);
        ProxyTarget proxy = resolveProxy();
        if (proxy != null) {
            String nonProxyHosts = resolveNonProxyHosts();
            httpClient = httpClient.proxy(spec -> {
                ProxyProvider.Builder builder = spec
                        .type(ProxyProvider.Proxy.HTTP)
                        .host(proxy.host())
                        .port(proxy.port());
                if (nonProxyHosts != null) {
                    builder.nonProxyHosts(nonProxyHosts);
                }
            });
        }
        return new ReactorClientHttpConnector(httpClient);
    }

    private WebClient buildWebClient(ClientHttpConnector connector) {
        return WebClient.builder()
                .clientConnector(connector)
                .codecs(configurer -> configurer.defaultCodecs()
                        .maxInMemorySize(WebFluxConfig.MAX_IN_MEMORY_SIZE))
                .build();
    }

    private static ConnectionProvider createConnectionProvider(String name, int maxConnections,
                                                              int pendingAcquireMaxCount) {
        return ConnectionProvider.builder(name)
                .maxConnections(maxConnections)
                .pendingAcquireMaxCount(pendingAcquireMaxCount)
                .pendingAcquireTimeout(Duration.ofSeconds(30))
                .maxIdleTime(Duration.ofSeconds(20))
                .maxLifeTime(Duration.ofMinutes(10))
                .metrics(true)
                .evictInBackground(Duration.ofSeconds(30))
                .lifo()
                .build();
    }

    /** 解析当前代理配置；返回 null 表示不使用代理。 */
    private ProxyTarget resolveProxy() {
        String mode = settingService.get("proxy_mode", "none");
        if ("none".equalsIgnoreCase(mode)) {
            return null;
        }
        String url;
        if ("system".equalsIgnoreCase(mode)) {
            url = firstNonBlank(
                    System.getenv("HTTPS_PROXY"),
                    System.getenv("HTTP_PROXY"),
                    System.getenv("https_proxy"),
                    System.getenv("http_proxy"),
                    fromSystemProperty("https.proxyHost", "https.proxyPort"),
                    fromSystemProperty("http.proxyHost", "http.proxyPort"));
        } else {
            url = settingService.get("proxy_url", "");
        }
        return parseProxyUrl(url);
    }

    private static String fromSystemProperty(String hostKey, String portKey) {
        String host = System.getProperty(hostKey);
        if (host == null || host.isBlank()) {
            return null;
        }
        String port = System.getProperty(portKey);
        return "http://" + host + (port != null && !port.isBlank() ? ":" + port : "");
    }

    private static String firstNonBlank(String... vals) {
        for (String v : vals) {
            if (v != null && !v.isBlank()) {
                return v;
            }
        }
        return null;
    }

    /**
     * 将 NO_PROXY/http.nonProxyHosts 转为 Reactor Netty 的通配符格式。
     * 环境变量通常使用逗号分隔，Reactor Netty 使用 | 分隔；同时补上
     * 本地回环地址，避免系统代理模式放大本机/Compose 内部请求。
     */
    static String normalizeNonProxyHosts(String raw) {
        Set<String> hosts = new LinkedHashSet<>(List.of("localhost", "127.*", "[::1]", "0.0.0.0"));
        if (raw == null || raw.isBlank()) {
            return String.join("|", hosts);
        }
        for (String part : raw.split("[,|]")) {
            String host = part.trim();
            if (host.isEmpty()) continue;
            if (host.contains("/")) continue; // Reactor 的主机名匹配不支持 CIDR
            if (host.startsWith(".")) host = "*" + host;
            int colon = host.lastIndexOf(':');
            if (colon > 0 && host.indexOf(':') == colon) {
                host = host.substring(0, colon); // NO_PROXY 允许 host:port
            }
            hosts.add(host);
        }
        return String.join("|", hosts);
    }

    private static String resolveNonProxyHosts() {
        String raw = firstNonBlank(
                System.getenv("NO_PROXY"),
                System.getenv("no_proxy"),
                System.getProperty("http.nonProxyHosts"));
        return normalizeNonProxyHosts(raw);
    }

    private static ProxyTarget parseProxyUrl(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            URI u = URI.create(raw.trim());
            String host = u.getHost();
            int port = u.getPort() > 0 ? u.getPort() : 7890;
            if (host != null && !host.isBlank()) {
                return new ProxyTarget(host, port);
            }
        } catch (Exception ignored) {
            // 非法代理地址：视为未配置
        }
        return null;
    }

    private record ProxyTarget(String host, int port) {
    }
}
