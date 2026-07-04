package com.banlan.llmgateway.core.codec.impl.anthropic;

import com.banlan.llmgateway.core.codec.RequestCodec;
import com.banlan.llmgateway.core.codec.ResponseCodec;
import com.banlan.llmgateway.core.ir.UnifiedChatRequest;
import com.banlan.llmgateway.core.ir.UnifiedChatResponse;
import com.banlan.llmgateway.core.ir.UnifiedContent;
import com.banlan.llmgateway.core.ir.UnifiedGenerationConfig;
import com.banlan.llmgateway.core.ir.UnifiedMessage;
import com.banlan.llmgateway.core.ir.UnifiedTool;
import com.banlan.llmgateway.core.ir.UnifiedUsage;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Anthropic Messages 编解码.
 * W3 实现: encode(IR -> Anthropic body) + decodeUpstream(Anthropic 响应 -> IR).
 * decode/encodeClient (Anthropic 做入口时用) 留 W4 A->O 反向时补.
 *
 * 关键差异 (DESIGN.md 6.2):
 *   - system: OpenAI 在 messages[role=system], Anthropic 顶层 system 字段. encode 时抽出.
 *   - max_tokens: Anthropic 必填, IR null 时默认 1024.
 *   - content: OpenAI string -> Anthropic [{"type":"text","text":...}] blocks.
 *   - stop_reason: end_turn->stop, max_tokens->length, tool_use->tool_calls, stop_sequence->stop.
 *   - usage: input_tokens/output_tokens, total = input+output (Anthropic 不返 total).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class AnthropicCodec implements RequestCodec, ResponseCodec {

    public static final String PROTOCOL = "ANTHROPIC";
    private static final String ANTHROPIC_VERSION = "2023-06-01";
    private static final int DEFAULT_MAX_TOKENS = 1024;

    private final ObjectMapper objectMapper;

    @Override
    public String protocol() {
        return PROTOCOL;
    }

    /** 出口: IR -> Anthropic Messages body. system 抽到顶层, max_tokens 兜底默认. */
    @Override
    public String encode(UnifiedChatRequest req) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("model", req.getModel());
        body.put("max_tokens", maxTokens(req));

        String system = extractSystem(req.getMessages());
        if (system != null && !system.isEmpty()) {
            body.put("system", system);
        }
        body.put("messages", toAnthropicMessages(req.getMessages()));

        if (req.getConfig() != null) {
            if (req.getConfig().getTemperature() != null) {
                body.put("temperature", req.getConfig().getTemperature());
            }
            if (req.getConfig().getTopP() != null) {
                body.put("top_p", req.getConfig().getTopP());
            }
            if (req.getConfig().getStop() != null && !req.getConfig().getStop().isEmpty()) {
                body.put("stop_sequences", req.getConfig().getStop());
            }
        }
        // W6: tools
        if (req.getTools() != null && !req.getTools().isEmpty()) {
            List<Map<String, Object>> tools = new ArrayList<>();
            for (UnifiedTool t : req.getTools()) {
                Map<String, Object> tool = new LinkedHashMap<>();
                tool.put("name", t.getName());
                if (t.getDescription() != null) {
                    tool.put("description", t.getDescription());
                }
                if (t.getInputSchema() != null) {
                    tool.put("input_schema", t.getInputSchema());
                }
                tools.add(tool);
            }
            body.put("tools", tools);
        }
        if (req.getToolChoice() != null) {
            body.put("tool_choice", req.getToolChoice());
        }
        if (req.isStream()) {
            body.put("stream", true);
        }
        return writeJson(body);
    }

    /** 出口响应: Anthropic 响应 -> IR. stop_reason/usage 映射. */
    @Override
    public UnifiedChatResponse decodeUpstream(String raw) {
        JsonNode root = readTree(raw);
        List<UnifiedContent> contents = new ArrayList<>();
        for (JsonNode block : root.path("content")) {
            String type = block.path("type").asText();
            if ("text".equals(type)) {
                contents.add(UnifiedContent.builder().type("text").text(block.path("text").asText()).build());
            } else if ("tool_use".equals(type)) {
                // W6: tool_use block, input 是对象
                contents.add(UnifiedContent.builder().type("tool_use")
                        .toolCallId(block.path("id").asText(null))
                        .toolName(block.path("name").asText(null))
                        .toolInput(nodeToObject(block.path("input")))
                        .build());
            }
        }
        UnifiedMessage message = UnifiedMessage.builder().role("assistant").contents(contents).build();
        String finishReason = mapStopReason(root.path("stop_reason").asText(null));

        UnifiedUsage usage = null;
        JsonNode u = root.path("usage");
        if (!u.isMissingNode() && !u.isNull()) {
            int inputTokens = u.path("input_tokens").asInt(0);
            int outputTokens = u.path("output_tokens").asInt(0);
            usage = UnifiedUsage.builder()
                    .promptTokens(inputTokens)
                    .completionTokens(outputTokens)
                    .totalTokens(inputTokens + outputTokens)
                    .build();
        }
        return UnifiedChatResponse.builder()
                .message(message)
                .finishReason(finishReason)
                .usage(usage)
                .build();
    }

    /** 入口: Anthropic body -> IR. 顶层 system 抽到 messages[role=system], content blocks -> contents. */
    @Override
    public UnifiedChatRequest decode(String rawBody) {
        JsonNode root = readTree(rawBody);
        String model = root.path("model").asText(null);

        List<UnifiedMessage> messages = new ArrayList<>();
        // 顶层 system -> IR messages[role=system]
        JsonNode systemNode = root.get("system");
        if (systemNode != null && !systemNode.isNull()) {
            String systemText = systemNode.isTextual() ? systemNode.asText() : systemNode.asText();
            messages.add(UnifiedMessage.builder().role("system")
                    .contents(List.of(UnifiedContent.builder().type("text").text(systemText).build())).build());
        }
        // messages: Anthropic content blocks -> IR contents (W4 仅 text)
        for (JsonNode m : root.path("messages")) {
            String role = m.path("role").asText();
            List<UnifiedContent> contents = new ArrayList<>();
            JsonNode content = m.path("content");
            if (content.isTextual()) {
                contents.add(UnifiedContent.builder().type("text").text(content.asText()).build());
            } else if (content.isArray()) {
                for (JsonNode block : content) {
                    String type = block.path("type").asText();
                    if ("text".equals(type)) {
                        contents.add(UnifiedContent.builder().type("text").text(block.path("text").asText()).build());
                    } else if ("tool_use".equals(type)) {
                        // W6: Anthropic input 是对象 (非字符串)
                        contents.add(UnifiedContent.builder().type("tool_use")
                                .toolCallId(block.path("id").asText(null))
                                .toolName(block.path("name").asText(null))
                                .toolInput(nodeToObject(block.path("input")))
                                .build());
                    } else if ("tool_result".equals(type)) {
                        // W6: tool_result, tool_use_id + content
                        contents.add(UnifiedContent.builder().type("tool_result")
                                .toolCallId(block.path("tool_use_id").asText(null))
                                .toolInput(nodeToObject(block.path("content")))
                                .build());
                    }
                }
            }
            messages.add(UnifiedMessage.builder().role(role).contents(contents).build());
        }

        // config: max_tokens (Anthropic 必填, 但入口 decode 仍按原值读) + temperature + top_p + stop_sequences
        UnifiedGenerationConfig config = null;
        JsonNode maxTokens = root.get("max_tokens");
        JsonNode temp = root.get("temperature");
        JsonNode topP = root.get("top_p");
        JsonNode stopSeq = root.get("stop_sequences");
        if (maxTokens != null || temp != null || topP != null || stopSeq != null) {
            List<String> stopList = null;
            if (stopSeq != null && !stopSeq.isNull() && stopSeq.isArray()) {
                stopList = new ArrayList<>();
                for (JsonNode s : stopSeq) {
                    stopList.add(s.asText());
                }
            }
            config = UnifiedGenerationConfig.builder()
                    .maxTokens(maxTokens != null && !maxTokens.isNull() ? maxTokens.asInt() : null)
                    .temperature(temp != null && !temp.isNull() ? temp.asDouble() : null)
                    .topP(topP != null && !topP.isNull() ? topP.asDouble() : null)
                    .stop(stopList)
                    .build();
        }
        boolean stream = root.path("stream").asBoolean(false);
        List<UnifiedTool> tools = parseAnthropicTools(root.path("tools"));
        String toolChoice = root.path("tool_choice").isTextual() ? root.path("tool_choice").asText() : null;
        return UnifiedChatRequest.builder()
                .model(model)
                .messages(messages)
                .config(config)
                .stream(stream)
                .tools(tools)
                .toolChoice(toolChoice)
                .build();
    }

    /** 入口响应: IR -> Anthropic 响应对象 (Map). stop_reason 反向映射, usage input/output. */
    @Override
    public Object encodeClient(UnifiedChatResponse resp) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("id", "msg_" + Long.toHexString(System.nanoTime()));
        body.put("type", "message");
        body.put("role", "assistant");
        body.put("model", "claude");

        List<Map<String, Object>> content = new ArrayList<>();
        if (resp.getMessage() != null && resp.getMessage().getContents() != null) {
            for (UnifiedContent c : resp.getMessage().getContents()) {
                if ("text".equals(c.getType())) {
                    Map<String, Object> block = new LinkedHashMap<>();
                    block.put("type", "text");
                    block.put("text", c.getText() == null ? "" : c.getText());
                    content.add(block);
                } else if ("tool_use".equals(c.getType())) {
                    // W6: tool_use block, input 对象
                    Map<String, Object> block = new LinkedHashMap<>();
                    block.put("type", "tool_use");
                    block.put("id", c.getToolCallId());
                    block.put("name", c.getToolName());
                    block.put("input", c.getToolInput() == null ? Map.of() : c.getToolInput());
                    content.add(block);
                }
            }
        }
        body.put("content", content);
        body.put("stop_reason", mapFinishReasonToAnthropic(resp.getFinishReason()));

        if (resp.getUsage() != null) {
            UnifiedUsage u = resp.getUsage();
            Map<String, Object> usage = new LinkedHashMap<>();
            usage.put("input_tokens", u.getPromptTokens() == null ? 0 : u.getPromptTokens());
            usage.put("output_tokens", u.getCompletionTokens() == null ? 0 : u.getCompletionTokens());
            body.put("usage", usage);
        }
        return body;
    }

    /** Anthropic max_tokens 必填: IR 有值用之, 否则默认 1024. */
    private int maxTokens(UnifiedChatRequest req) {
        if (req.getConfig() != null && req.getConfig().getMaxTokens() != null) {
            return req.getConfig().getMaxTokens();
        }
        return DEFAULT_MAX_TOKENS;
    }

    /** 从 IR messages 抽 system (OpenAI system role). 多个 system 拼接. */
    private String extractSystem(List<UnifiedMessage> messages) {
        if (messages == null) {
            return null;
        }
        StringBuilder sb = new StringBuilder();
        for (UnifiedMessage m : messages) {
            if ("system".equals(m.getRole())) {
                for (UnifiedContent c : m.getContents() == null ? List.<UnifiedContent>of() : m.getContents()) {
                    if ("text".equals(c.getType()) && c.getText() != null) {
                        if (sb.length() > 0) {
                            sb.append("\n");
                        }
                        sb.append(c.getText());
                    }
                }
            }
        }
        return sb.length() == 0 ? null : sb.toString();
    }

    /** IR messages -> Anthropic messages (跳过 system, 它已抽到顶层). */
    private List<Map<String, Object>> toAnthropicMessages(List<UnifiedMessage> messages) {
        List<Map<String, Object>> out = new ArrayList<>();
        if (messages == null) {
            return out;
        }
        for (UnifiedMessage m : messages) {
            if ("system".equals(m.getRole())) {
                continue;
            }
            Map<String, Object> msg = new LinkedHashMap<>();
            msg.put("role", m.getRole());
            msg.put("content", toContentBlocks(m.getContents()));
            out.add(msg);
        }
        return out;
    }

    private List<Map<String, Object>> toContentBlocks(List<UnifiedContent> contents) {
        List<Map<String, Object>> blocks = new ArrayList<>();
        if (contents == null) {
            return blocks;
        }
        for (UnifiedContent c : contents) {
            if ("text".equals(c.getType())) {
                Map<String, Object> b = new LinkedHashMap<>();
                b.put("type", "text");
                b.put("text", c.getText() == null ? "" : c.getText());
                blocks.add(b);
            } else if ("tool_use".equals(c.getType())) {
                // W6: tool_use block, input 是对象 (非字符串)
                Map<String, Object> b = new LinkedHashMap<>();
                b.put("type", "tool_use");
                b.put("id", c.getToolCallId());
                b.put("name", c.getToolName());
                b.put("input", c.getToolInput() == null ? Map.of() : c.getToolInput());
                blocks.add(b);
            } else if ("tool_result".equals(c.getType())) {
                // W6: tool_result block, tool_use_id + content
                Map<String, Object> b = new LinkedHashMap<>();
                b.put("type", "tool_result");
                b.put("tool_use_id", c.getToolCallId());
                b.put("content", c.getToolInput() == null ? "" : c.getToolInput());
                blocks.add(b);
            }
            // image_url -> Anthropic image block 留 W5+
        }
        return blocks;
    }

    /** Anthropic tools[] -> IR tools. name/description 在顶层, input_schema -> inputSchema. */
    private List<UnifiedTool> parseAnthropicTools(JsonNode toolsNode) {
        if (toolsNode == null || !toolsNode.isArray()) {
            return null;
        }
        List<UnifiedTool> tools = new ArrayList<>();
        for (JsonNode t : toolsNode) {
            tools.add(UnifiedTool.builder()
                    .name(t.path("name").asText(null))
                    .description(t.path("description").asText(null))
                    .inputSchema(nodeToObject(t.path("input_schema")))
                    .build());
        }
        return tools;
    }

    /** JsonNode -> Java 对象. 用 convertValue 转 native 类型 (Map/List/String). */
    private Object nodeToObject(JsonNode node) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return null;
        }
        try {
            return objectMapper.convertValue(node, Object.class);
        } catch (Exception e) {
            return null;
        }
    }

    /** Anthropic stop_reason -> IR(OpenAI 风格) finishReason. */
    private String mapStopReason(String stopReason) {
        if (stopReason == null) {
            return null;
        }
        return switch (stopReason) {
            case "end_turn", "stop_sequence" -> "stop";
            case "max_tokens" -> "length";
            case "tool_use" -> "tool_calls";
            default -> "stop";
        };
    }

    /** IR finishReason (OpenAI 风格) -> Anthropic stop_reason (反向映射). */
    private String mapFinishReasonToAnthropic(String finishReason) {
        if (finishReason == null) {
            return "end_turn";
        }
        return switch (finishReason) {
            case "stop" -> "end_turn";
            case "length" -> "max_tokens";
            case "tool_calls" -> "tool_use";
            case "content_filter" -> "end_turn";
            default -> "end_turn";
        };
    }

    private JsonNode readTree(String raw) {
        try {
            return objectMapper.readTree(raw);
        } catch (Exception e) {
            throw new IllegalArgumentException("invalid json: " + e.getMessage(), e);
        }
    }

    private String writeJson(Map<String, Object> body) {
        try {
            return objectMapper.writeValueAsString(body);
        } catch (Exception e) {
            throw new IllegalArgumentException("failed to encode: " + e.getMessage(), e);
        }
    }
}
