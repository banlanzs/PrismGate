package com.banlan.prismgate.gateway.resilience;

import com.banlan.prismgate.core.ir.UnifiedChatRequest;
import com.banlan.prismgate.core.ir.UnifiedContent;
import com.banlan.prismgate.core.ir.UnifiedMessage;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;

/**
 * 缓存 key 构造: model + messages + config + tools 的稳定 hash.
 * 仅对请求的"语义内容"hash, 不含无关字段 (stream/用户无关).
 */
@Component
public class CacheKeyBuilder {

    /** 构造缓存 key: channelId + model + messages + config + tools 内容的 SHA-256. */
    public String build(UnifiedChatRequest req, Long channelId) {
        StringBuilder sb = new StringBuilder();
        sb.append("v3:");             // v3 纳入图片、工具调用内容和 toolChoice
        sb.append(channelId != null ? channelId : "null").append("|");
        sb.append(nullToEmpty(req.getModel())).append("|");

        if (req.getMessages() != null) {
            for (UnifiedMessage m : req.getMessages()) {
                sb.append(nullToEmpty(m.getRole())).append(":");
                if (m.getContents() != null) {
                    for (UnifiedContent c : m.getContents()) {
                        sb.append(nullToEmpty(c.getType())).append(",");
                        sb.append(nullToEmpty(c.getText())).append(",");
                        sb.append(nullToEmpty(c.getImageUrl())).append(",");
                        sb.append(nullToEmpty(c.getToolCallId())).append(",");
                        sb.append(nullToEmpty(c.getToolName())).append(",");
                        sb.append(c.getToolInput() != null ? c.getToolInput().toString() : "").append(",");
                    }
                }
                sb.append("|");
            }
        }
        sb.append("toolChoice=").append(nullToEmpty(req.getToolChoice())).append("|");
        if (req.getConfig() != null) {
            sb.append("t=").append(req.getConfig().getTemperature()).append(",");
            sb.append("m=").append(req.getConfig().getMaxTokens()).append(",");
            sb.append("p=").append(req.getConfig().getTopP()).append(",");
            if (req.getConfig().getStop() != null) {
                sb.append("s=").append(String.join(",", req.getConfig().getStop())).append(",");
            }
        }
        if (req.getTools() != null && !req.getTools().isEmpty()) {
            for (var tool : req.getTools()) {
                sb.append("tool:").append(nullToEmpty(tool.getName())).append(",");
                sb.append(nullToEmpty(tool.getDescription())).append(",");
                sb.append(tool.getInputSchema() != null ? tool.getInputSchema().toString() : "").append("|");
            }
        }
        return sha256(sb.toString());
    }

    private String nullToEmpty(String s) {
        return s == null ? "" : s;
    }

    private String sha256(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (Exception e) {
            // 兜底: 直接用 input hashCode (碰撞概率高但能用)
            return "fallback:" + Integer.toHexString(input.hashCode());
        }
    }
}
