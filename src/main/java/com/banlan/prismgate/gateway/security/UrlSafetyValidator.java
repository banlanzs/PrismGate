package com.banlan.prismgate.gateway.security;

import com.banlan.prismgate.gateway.exception.ClientSafeErrors;
import com.banlan.prismgate.gateway.exception.GatewayException;

import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;

/**
 * SSRF 防护：校验"由用户输入拼出、随后由服务端发起请求"的 URL 是否安全。
 *
 * 应用场景：管理后台 {@code /admin/ui/api/fetch-models} 接收前端传入的 baseUrl 后，服务端用 WebClient
 * 直接发请求。若不校验，攻击者可传 {@code http://169.254.169.254/...}（云 metadata）、
 * {@code http://127.0.0.1:6379}（内网 Redis）等做内网探测/SSRF。
 *
 * 策略（简历项目层面的实用防护，不做白名单以免拦掉用户自建中转站）：
 *   1. 协议只允许 http / https；
 *   2. 解析 host 到 IP（含 DNS，故本方法为阻塞调用，须放 boundedElastic），
 *      拒绝环回 / 链路本地(含 metadata 169.254.169.254) / 站点本地 / 通配 / 组播 / IPv6 ULA。
 *
 * 已知限制：不防 DNS rebinding（校验时解析到公网 IP、实际请求时再解析到内网）。生产环境需在连接层
 * 固定已校验 IP，或用 egress 代理白名单。此处作为 MVP 标注。
 */
public final class UrlSafetyValidator {

    private UrlSafetyValidator() {
    }

    /** 校验 URL 安全；不安全时抛 {@link GatewayException}(400)。含 DNS 解析，请在 boundedElastic 调用。 */
    public static void validate(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) {
            throw badRequest(ClientSafeErrors.BASE_URL_REQUIRED);
        }
        URI uri;
        try {
            uri = URI.create(rawUrl.trim());
        } catch (IllegalArgumentException e) {
            throw badRequest(ClientSafeErrors.BASE_URL_INVALID);
        }
        String scheme = uri.getScheme();
        if (scheme == null || !(scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https"))) {
            throw badRequest(ClientSafeErrors.BASE_URL_SCHEME);
        }
        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            throw badRequest(ClientSafeErrors.BASE_URL_HOST_MISSING);
        }

        InetAddress[] addresses;
        try {
            addresses = InetAddress.getAllByName(host);
        } catch (UnknownHostException e) {
            throw badRequest(ClientSafeErrors.BASE_URL_UNRESOLVABLE);
        }
        for (InetAddress addr : addresses) {
            if (isForbidden(addr)) {
                throw badRequest(ClientSafeErrors.BASE_URL_FORBIDDEN);
            }
        }
    }

    /** 内网/保留地址判定：环回、链路本地、站点本地、通配、组播，以及 IPv6 ULA(fc00::/7)。 */
    private static boolean isForbidden(InetAddress addr) {
        if (addr.isLoopbackAddress()      // 127.0.0.0/8, ::1
                || addr.isLinkLocalAddress()   // 169.254.0.0/16 (含 metadata 169.254.169.254), fe80::/10
                || addr.isSiteLocalAddress()   // 10/8, 172.16/12, 192.168/16, fec0::/10
                || addr.isAnyLocalAddress()    // 0.0.0.0, ::
                || addr.isMulticastAddress()) {
            return true;
        }
        // IPv6 唯一本地地址 fc00::/7（isSiteLocalAddress 不覆盖），判首字节高 7 位为 1111110。
        byte[] bytes = addr.getAddress();
        if (bytes.length == 16) {
            int first = bytes[0] & 0xFF;
            return (first & 0xFE) == 0xFC;
        }
        return false;
    }

    private static GatewayException badRequest(String message) {
        return new GatewayException(400, "invalid_request_error", "invalid_base_url", message);
    }
}
