package com.banlan.prismgate.gateway.exception;

import com.banlan.prismgate.infra.entity.Channel;

import java.util.regex.Pattern;

/**
 * 客户端可见错误文案与内部排障细节分离。
 *
 * <p>对外（GatewayException / HTTP 响应）：禁止 URL、host、channelId、渠道名、上游原始 body。
 * 对内（usage_log.message / debug_log / 服务端日志）：可含完整 target 与上游摘要。
 */
public final class ClientSafeErrors {

    private static final Pattern URL_PATTERN = Pattern.compile(
            "(?i)https?://\\S+|www\\.\\S+");
    private static final Pattern CHANNEL_META = Pattern.compile(
            "(?i)\\[\\s*channelId\\s*=\\s*[^\\]]+]|"
                    + "channelId\\s*=\\s*\\d+|"
                    + "\\bname\\s*=\\s*[^,\\]\\s]+|"
                    + "\\bfor channel:?\\s*\\d+|"
                    + "\\bchannel:?\\s*\\d+|"
                    + "\\bchannel not found:?\\s*\\d+|"
                    + "\\bimage provider:?\\s*\\d+|"
                    + "\\bnot available:?\\s*\\d+");
    private static final Pattern IPV4_HOST = Pattern.compile(
            "\\b(?:\\d{1,3}\\.){3}\\d{1,3}(?::\\d+)?\\b");
    private static final Pattern HOST_PORT = Pattern.compile(
            "(?i)\\b[a-z0-9][a-z0-9.-]*\\.[a-z]{2,}(?::\\d+)?\\b");
    /** 含 target 特征则整句收敛，不依赖正则是否剥净。 */
    private static final Pattern TARGET_HINT = Pattern.compile(
            "(?i)https?://|www\\.|channelId|baseUrl|base_url|/v1/|/v1beta/|"
                    + "\\b\\d{1,3}(?:\\.\\d{1,3}){3}\\b|"
                    + "channel[^\\n]{0,40}\\d+|for channel|channel not found");

    private ClientSafeErrors() {
    }

    /** 上游 HTTP 错误：客户端可见固定文案（可含状态码与安全 code）。 */
    public static String publicUpstream(int upstreamStatus) {
        if (upstreamStatus == 429) {
            return "upstream rate limited; please retry later";
        }
        if (upstreamStatus == 401 || upstreamStatus == 403) {
            return "upstream authentication failed";
        }
        if (upstreamStatus >= 400 && upstreamStatus < 500) {
            return "upstream rejected the request (" + upstreamStatus + ")";
        }
        if (upstreamStatus >= 500) {
            return "upstream service temporarily unavailable (" + upstreamStatus + ")";
        }
        return "upstream request failed";
    }

    public static String publicUnreachable() {
        return "upstream service unreachable";
    }

    public static String publicAllChannelsFailed() {
        return "all upstream channels failed";
    }

    public static String publicEmptyImage() {
        return "upstream returned no image data";
    }

    public static String publicStreamFailed() {
        return "stream failed";
    }

    /**
     * 内部排障摘要：可含 URL / channel 元数据 / 上游 body 截断。
     * 仅写入 usage_log、debug、服务端日志，禁止作为 GatewayException.message。
     */
    public static String internalUpstream(int status, String body, String requestUrl, Channel channel) {
        StringBuilder sb = new StringBuilder("upstream returned ").append(status);
        if (requestUrl != null && !requestUrl.isBlank()) {
            sb.append(" · ").append(requestUrl.trim());
        }
        if (channel != null) {
            sb.append(" [channelId=").append(channel.getId())
                    .append(", name=").append(channel.getName()).append("]");
        }
        if (body != null && !body.isBlank()) {
            String t = body.trim();
            boolean html = t.regionMatches(true, 0, "<!DOCTYPE", 0, 9)
                    || t.regionMatches(true, 0, "<html", 0, 5);
            if (html) {
                sb.append(" (HTML error page)");
            } else {
                String snippet = t.replaceAll("\\s+", " ");
                if (snippet.length() > 200) snippet = snippet.substring(0, 200) + "…";
                sb.append(": ").append(snippet);
            }
        }
        return sb.toString();
    }

    public static String internalUnreachable(String cause, String requestUrl, Channel channel) {
        StringBuilder sb = new StringBuilder(
                cause == null || cause.isBlank() ? "upstream unreachable" : cause.trim());
        if (requestUrl != null && !requestUrl.isBlank()) {
            sb.append(" · ").append(requestUrl.trim());
        }
        if (channel != null) {
            sb.append(" [channelId=").append(channel.getId())
                    .append(", name=").append(channel.getName()).append("]");
        }
        return sb.toString();
    }

    /**
     * 防御性消毒：若某路径仍把内部细节塞进了对外 message，剥除 URL/渠道元数据后再返回。
     * 已知安全的短文案原样返回。
     */
    public static String sanitizeForClient(String message) {
        if (message == null || message.isBlank()) {
            return "request failed";
        }
        String m = message.trim();
        // 已是固定安全文案
        if (isKnownSafe(m)) {
            return m;
        }
        // 一旦命中 target 特征：不再尝试「清洗后保留」，直接安全收敛
        if (TARGET_HINT.matcher(m).find() || CHANNEL_META.matcher(m).find()) {
            int status = extractStatusToken(m);
            if (status > 0) return publicUpstream(status);
            if (m.toLowerCase().contains("unreachable") || m.toLowerCase().contains("connection")) {
                return publicUnreachable();
            }
            if (m.toLowerCase().contains("all channel") || m.toLowerCase().contains("all upstream")) {
                return publicAllChannelsFailed();
            }
            if (m.toLowerCase().contains("model") && m.toLowerCase().contains("not")) {
                return "No available channel for the requested model";
            }
            if (m.toLowerCase().contains("channel")) {
                return "requested channel is not available";
            }
            return "upstream request failed";
        }
        String cleaned = URL_PATTERN.matcher(m).replaceAll("");
        cleaned = CHANNEL_META.matcher(cleaned).replaceAll("");
        cleaned = IPV4_HOST.matcher(cleaned).replaceAll("");
        cleaned = cleaned.replaceAll("\\s{2,}", " ").replaceAll("·\\s*·", "·").trim();
        if (cleaned.isBlank() || cleaned.length() < 3) {
            return "upstream request failed";
        }
        if (cleaned.startsWith("upstream returned")) {
            int status = extractStatusToken(m);
            return status > 0 ? publicUpstream(status) : "upstream request failed";
        }
        if (cleaned.length() > 180) {
            cleaned = cleaned.substring(0, 180) + "…";
        }
        return cleaned;
    }

    private static boolean isKnownSafe(String m) {
        // 白名单只认「无 target 痕迹」的固定句；含数字 ID / URL 特征的一律不放行
        if (TARGET_HINT.matcher(m).find() || CHANNEL_META.matcher(m).find()) {
            return false;
        }
        return m.equals(publicUnreachable())
                || m.equals(publicAllChannelsFailed())
                || m.equals(publicEmptyImage())
                || m.equals(publicStreamFailed())
                || m.equals("requested channel is not available")
                || m.equals("requested channel is not an image provider")
                || m.equals("image channel is misconfigured")
                || m.equals("No available channel for the requested model")
                || m.equals("No available model mapping for the requested channel")
                || m.equals("stream codec not available")
                || m.equals("failed to decode request")
                || m.equals("failed to encode request")
                || m.equals("failed to decode upstream response")
                || m.equals("failed to encode client response")
                || m.startsWith("upstream rate limited")
                || m.startsWith("upstream authentication failed")
                || m.startsWith("upstream rejected the request")
                || m.startsWith("upstream service temporarily unavailable")
                || m.startsWith("upstream service unreachable")
                || m.startsWith("upstream request failed")
                || m.startsWith("rate limit exceeded")
                || m.startsWith("IP rate limit exceeded")
                || m.startsWith("token quota exceeded")
                || m.startsWith("field 'model' is required")
                || m.startsWith("model is required")
                || m.startsWith("prompt is required")
                || m.startsWith("API key")
                || m.startsWith("malformed request")
                || m.startsWith("image generation requires")
                || m.startsWith("internal server error")
                || m.equals("client user agent is not in the allowlist")
                || m.equals("API key required")
                || m.equals("API key not found or disabled")
                || m.equals("authentication temporarily unavailable")
                // 纯校验类短句：无数字、无 host
                || (m.startsWith("invalid") && !m.matches(".*\\d{2,}.*"));
    }

    private static int extractStatusToken(String m) {
        try {
            int idx = m.indexOf("upstream returned ");
            if (idx < 0) return 0;
            int start = idx + "upstream returned ".length();
            int end = start;
            while (end < m.length() && Character.isDigit(m.charAt(end))) end++;
            if (end > start) return Integer.parseInt(m.substring(start, end));
        } catch (Exception ignored) {
        }
        return 0;
    }
}
