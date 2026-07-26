package com.banlan.prismgate.core.codec.impl.openai;

import com.banlan.prismgate.core.codec.RequestCodec;
import com.banlan.prismgate.core.codec.ResponseCodec;
import com.banlan.prismgate.core.codec.StreamCodec;
import com.banlan.prismgate.core.ir.UnifiedChatRequest;
import com.banlan.prismgate.core.ir.UnifiedChatResponse;
import com.banlan.prismgate.core.ir.UnifiedContent;
import com.banlan.prismgate.core.ir.UnifiedGenerationConfig;
import com.banlan.prismgate.core.ir.UnifiedMessage;
import com.banlan.prismgate.core.ir.UnifiedStreamChunk;
import com.banlan.prismgate.core.ir.UnifiedTool;
import com.banlan.prismgate.core.ir.UnifiedUsage;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * OpenAI Chat Completions 编解码.
 * W3 实现: decode(入口 OpenAI body -> IR) + encodeClient(IR -> OpenAI 响应).
 * encode/decodeUpstream (OpenAI 做出口时用) 留 W4 A->O 时补.
 *
 * 协议常量: protocol() 返回 "OPENAI_CHAT", 与 channel.protocol 字段匹配.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OpenAIChatCodec implements RequestCodec, ResponseCodec, StreamCodec {

    public static final String PROTOCOL = "OPENAI_CHAT";

    private final ObjectMapper objectMapper;

    @Override
    public String protocol() {
        return PROTOCOL;
    }

    /** 入口: OpenAI Chat body -> IR. 文本对话 + system + config + tools/tool_calls/tool_result (W6). */
    @Override
    public UnifiedChatRequest decode(String rawBody) {
        return decode(readTree(rawBody));
    }

    @Override
    public UnifiedChatRequest decode(JsonNode root) {
        String model = root.path("model").asText(null);
        List<UnifiedMessage> messages = new ArrayList<>();
        for (JsonNode m : root.path("messages")) {
            String role = m.path("role").asText();
            List<UnifiedContent> contents = new ArrayList<>();
            JsonNode content = m.path("content");
            if (content.isTextual() && !"tool".equals(role)) {
                // role=tool 的 content 是工具结果, 不当普通 text 处理 (下面转 tool_result)
                contents.add(UnifiedContent.builder().type("text").text(content.asText()).build());
            } else if (content.isArray()) {
                for (JsonNode part : content) {
                    String type = part.path("type").asText();
                    if ("text".equals(type)) {
                        contents.add(UnifiedContent.builder().type("text").text(part.path("text").asText()).build());
                    } else if ("image_url".equals(type)) {
                        contents.add(UnifiedContent.builder().type("image_url")
                                .imageUrl(part.path("image_url").path("url").asText()).build());
                    }
                }
            }
            // W6: assistant 的 tool_calls -> IR tool_use contents (arguments 是 JSON 字符串, 二次解析)
            JsonNode toolCalls = m.path("tool_calls");
            if (toolCalls.isArray()) {
                for (JsonNode tc : toolCalls) {
                    String id = tc.path("id").asText(null);
                    JsonNode fn = tc.path("function");
                    String name = fn.path("name").asText(null);
                    Object input = parseJsonArg(fn.path("arguments"));
                    contents.add(UnifiedContent.builder()
                            .type("tool_use").toolCallId(id).toolName(name).toolInput(input).build());
                }
            }
            // W6: role:tool message -> IR tool_result content (toolInput 存结果)
            if ("tool".equals(role)) {
                String toolCallId = m.path("tool_call_id").asText(null);
                Object result = parseJsonArg(content);
                contents.add(UnifiedContent.builder()
                        .type("tool_result").toolCallId(toolCallId).toolInput(result).build());
            }
            messages.add(UnifiedMessage.builder().role(role).contents(contents).build());
        }
        UnifiedGenerationConfig config = parseConfig(root);
        boolean stream = root.path("stream").asBoolean(false);
        List<UnifiedTool> tools = parseTools(root.path("tools"));
        String toolChoice = parseToolChoice(root.get("tool_choice"));
        return UnifiedChatRequest.builder()
                .model(model)
                .messages(messages)
                .config(config)
                .stream(stream)
                .tools(tools)
                .toolChoice(toolChoice)
                .build();
    }

    /** 出口: IR -> OpenAI Chat body. system 放 messages[role=system], assistant tool_use -> tool_calls, tool_result -> role:tool. */
    @Override
    public String encode(UnifiedChatRequest req) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("model", req.getModel());

        List<Map<String, Object>> messages = new ArrayList<>();
        if (req.getMessages() != null) {
            for (UnifiedMessage m : req.getMessages()) {
                Map<String, Object> msg = new LinkedHashMap<>();
                // Responses→Chat 转换：developer 角色映射为 system（Chat API 不认 developer）
                String role = "developer".equals(m.getRole()) ? "system" : m.getRole();
                msg.put("role", role);
                // 分离 tool_use: assistant 的 tool_calls 是独立数组, 不在 content
                List<Map<String, Object>> toolCalls = new ArrayList<>();
                List<UnifiedContent> nonToolUseContents = new ArrayList<>();
                boolean isToolResultMessage = false;
                if (m.getContents() != null) {
                    for (UnifiedContent c : m.getContents()) {
                        if ("tool_use".equals(c.getType())) {
                            Map<String, Object> tc = new LinkedHashMap<>();
                            tc.put("id", c.getToolCallId());
                            tc.put("type", "function");
                            Map<String, Object> fn = new LinkedHashMap<>();
                            fn.put("name", c.getToolName());
                            // OpenAI arguments 是 JSON 字符串 (二次序列化)
                            fn.put("arguments", toJsonString(c.getToolInput()));
                            tc.put("function", fn);
                            toolCalls.add(tc);
                        } else if ("tool_result".equals(c.getType())) {
                            isToolResultMessage = true;
                        } else {
                            nonToolUseContents.add(c);
                        }
                    }
                }
                if ("assistant".equals(m.getRole()) && !toolCalls.isEmpty()) {
                    // assistant 调工具时 content 设 null, tool_calls 独立
                    msg.put("content", nonToolUseContents.isEmpty() ? null : toOpenAiContent(nonToolUseContents));
                    msg.put("tool_calls", toolCalls);
                } else if (isToolResultMessage) {
                    // role:tool message: tool_call_id + content (结果字符串)
                    msg.put("role", "tool");
                    UnifiedContent resultContent = findToolResult(m.getContents());
                    msg.put("content", resultContent == null ? "" : resultAsString(resultContent));
                    msg.put("tool_call_id", resultContent == null ? null : resultContent.getToolCallId());
                } else {
                    msg.put("content", toOpenAiContent(nonToolUseContents));
                }
                messages.add(msg);
            }
        }
        body.put("messages", messages);

        // W6: tools（缺 name 丢弃；缺 parameters 时补空 object schema，避免上游 422）
        if (req.getTools() != null && !req.getTools().isEmpty()) {
            List<Map<String, Object>> tools = new ArrayList<>();
            for (UnifiedTool t : req.getTools()) {
                if (t.getName() == null || t.getName().isBlank()) {
                    continue;
                }
                Map<String, Object> fn = new LinkedHashMap<>();
                fn.put("name", t.getName());
                if (t.getDescription() != null) {
                    fn.put("description", t.getDescription());
                }
                fn.put("parameters", t.getInputSchema() != null
                        ? t.getInputSchema() : emptyObjectSchema());
                Map<String, Object> tool = new LinkedHashMap<>();
                tool.put("type", "function");
                tool.put("function", fn);
                tools.add(tool);
            }
            if (!tools.isEmpty()) {
                body.put("tools", tools);
            }
        }
        if (req.getToolChoice() != null) {
            body.put("tool_choice", req.getToolChoice());
        }

        if (req.getConfig() != null) {
            if (req.getConfig().getTemperature() != null) {
                body.put("temperature", req.getConfig().getTemperature());
            }
            if (req.getConfig().getMaxTokens() != null) {
                body.put("max_tokens", req.getConfig().getMaxTokens());
            }
            if (req.getConfig().getTopP() != null) {
                body.put("top_p", req.getConfig().getTopP());
            }
            if (req.getConfig().getStop() != null && !req.getConfig().getStop().isEmpty()) {
                body.put("stop", req.getConfig().getStop());
            }
        }
        if (req.isStream()) {
            body.put("stream", true);
            // 让上游在末尾 chunk 返回 usage，供计费/日志落盘
            body.put("stream_options", Map.of("include_usage", true));
        }
        return writeJson(body);
    }

    /** 出口响应: OpenAI 上游响应 -> IR. choices[0].message.content -> text block, finish_reason 直传. */
    @Override
    public UnifiedChatResponse decodeUpstream(String raw) {
        JsonNode root = readTree(raw);
        JsonNode choice = root.path("choices").path(0);
        JsonNode message = choice.path("message");

        List<UnifiedContent> contents = new ArrayList<>();
        String text = message.path("content").asText("");
        if (!text.isEmpty()) {
            contents.add(UnifiedContent.builder().type("text").text(text).build());
        }
        // W6: tool_calls -> IR tool_use (arguments 二次解析)
        JsonNode toolCalls = message.path("tool_calls");
        if (toolCalls.isArray()) {
            for (JsonNode tc : toolCalls) {
                JsonNode fn = tc.path("function");
                contents.add(UnifiedContent.builder()
                        .type("tool_use")
                        .toolCallId(tc.path("id").asText(null))
                        .toolName(fn.path("name").asText(null))
                        .toolInput(parseJsonArg(fn.path("arguments")))
                        .build());
            }
        }
        UnifiedMessage msg = UnifiedMessage.builder().role("assistant").contents(contents).build();

        String finishReason = mapFinishReasonFromOpenAi(choice.path("finish_reason").asText(null));

        UnifiedUsage usage = null;
        JsonNode u = root.path("usage");
        if (!u.isMissingNode() && !u.isNull()) {
            usage = UnifiedUsage.builder()
                    .promptTokens(u.path("prompt_tokens").asInt(0))
                    .completionTokens(u.path("completion_tokens").asInt(0))
                    .totalTokens(u.path("total_tokens").asInt(0))
                    .cacheReadTokens(u.path("prompt_tokens_details").path("cached_tokens").asInt(0))
                    .cacheWriteTokens(0)
                    .build();
        }
        return UnifiedChatResponse.builder()
                .message(msg)
                .finishReason(finishReason)
                .usage(usage)
                .build();
    }

    /** 入口响应: IR -> OpenAI 响应对象 (Map, 保持字段顺序, 由调用方序列化). */
    @Override
    public Object encodeClient(UnifiedChatResponse resp) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("id", "chatcmpl-" + Long.toHexString(System.nanoTime()));
        body.put("object", "chat.completion");
        body.put("created", System.currentTimeMillis() / 1000);
        Map<String, Object> choice = new LinkedHashMap<>();
        choice.put("index", 0);
        Map<String, Object> message = new LinkedHashMap<>();
        message.put("role", "assistant");
        message.put("content", extractText(resp.getMessage()));
        // W6: IR tool_use -> tool_calls
        List<Map<String, Object>> toolCalls = new ArrayList<>();
        if (resp.getMessage() != null && resp.getMessage().getContents() != null) {
            for (UnifiedContent c : resp.getMessage().getContents()) {
                if ("tool_use".equals(c.getType())) {
                    Map<String, Object> tc = new LinkedHashMap<>();
                    tc.put("id", c.getToolCallId());
                    tc.put("type", "function");
                    Map<String, Object> fn = new LinkedHashMap<>();
                    fn.put("name", c.getToolName());
                    fn.put("arguments", toJsonString(c.getToolInput()));
                    tc.put("function", fn);
                    toolCalls.add(tc);
                }
            }
        }
        if (!toolCalls.isEmpty()) {
            message.put("tool_calls", toolCalls);
        }
        choice.put("message", message);
        choice.put("finish_reason", mapFinishReasonToOpenAi(resp.getFinishReason()));
        List<Map<String, Object>> choices = new ArrayList<>();
        choices.add(choice);
        body.put("choices", choices);
        if (resp.getUsage() != null) {
            UnifiedUsage u = resp.getUsage();
            Map<String, Object> usage = new LinkedHashMap<>();
            usage.put("prompt_tokens", u.getPromptTokens() == null ? 0 : u.getPromptTokens());
            usage.put("completion_tokens", u.getCompletionTokens() == null ? 0 : u.getCompletionTokens());
            usage.put("total_tokens", u.getTotalTokens() == null ? 0 : u.getTotalTokens());
            usage.put("prompt_tokens_details", Map.of("cached_tokens", u.getCacheReadTokens() == null ? 0 : u.getCacheReadTokens()));
            body.put("usage", usage);
        }
        return body;
    }

    /** 出口响应: OpenAI 上游响应 -> IR. (W4 起实现, 见上) */

    private UnifiedGenerationConfig parseConfig(JsonNode root) {
        JsonNode temp = root.get("temperature");
        // 官方新字段 max_completion_tokens 优先于 legacy max_tokens
        JsonNode maxCompletion = root.get("max_completion_tokens");
        JsonNode maxTokens = root.get("max_tokens");
        JsonNode topP = root.get("top_p");
        JsonNode stop = root.get("stop");
        if (temp == null && maxCompletion == null && maxTokens == null && topP == null && stop == null) {
            return null;
        }
        List<String> stopList = null;
        if (stop != null && !stop.isNull()) {
            stopList = new ArrayList<>();
            if (stop.isTextual()) {
                stopList.add(stop.asText());
            } else if (stop.isArray()) {
                for (JsonNode s : stop) {
                    stopList.add(s.asText());
                }
            }
        }
        Integer maxTok = null;
        if (maxCompletion != null && !maxCompletion.isNull()) {
            maxTok = maxCompletion.asInt();
        } else if (maxTokens != null && !maxTokens.isNull()) {
            maxTok = maxTokens.asInt();
        }
        return UnifiedGenerationConfig.builder()
                .temperature(temp != null && !temp.isNull() ? temp.asDouble() : null)
                .maxTokens(maxTok)
                .topP(topP != null && !topP.isNull() ? topP.asDouble() : null)
                .stop(stopList)
                .build();
    }

    // ===== StreamCodec =====

    /**
     * 上游 SSE chunk -> IR chunk.
     * 支持 delta.content 文本、delta.tool_calls 累积（在 finish_reason=tool_calls 时吐出完整 tool_use）。
     */
    @Override
    public Flux<UnifiedStreamChunk> decodeUpstreamStream(Flux<ServerSentEvent<String>> upstream) {
        // index -> 累积中的 tool call（OpenAI 流式按 index 增量）
        java.util.Map<Integer, ToolCallAccum> toolAcc = new java.util.TreeMap<>();
        return upstream.concatMap(sse -> {
            String data = sse.data();
            if (data == null || "[DONE]".equals(data)) {
                return Flux.empty();
            }
            JsonNode root = readTree(data);
            JsonNode usageNode = root.path("usage");
            UnifiedUsage usage = usageNode.isMissingNode() || usageNode.isNull() ? null : UnifiedUsage.builder()
                    .promptTokens(usageNode.path("prompt_tokens").asInt(0))
                    .completionTokens(usageNode.path("completion_tokens").asInt(0))
                    .totalTokens(usageNode.path("total_tokens").asInt(0))
                    .cacheReadTokens(usageNode.path("prompt_tokens_details").path("cached_tokens").asInt(0))
                    .cacheWriteTokens(0)
                    .build();
            JsonNode choice = root.path("choices").path(0);
            JsonNode delta = choice.path("delta");
            String text = delta.path("content").asText("");
            // 推理字段各家命名不一：DeepSeek/Qwen 用 reasoning_content，另有 reasoning / thinking
            String reasoning = firstNonBlank(delta.path("reasoning_content").asText(""),
                    delta.path("reasoning").asText(""), delta.path("thinking").asText(""));
            String finishReason = choice.has("finish_reason") && !choice.path("finish_reason").isNull()
                    ? mapFinishReasonFromOpenAi(choice.path("finish_reason").asText(null)) : null;

            JsonNode toolCalls = delta.path("tool_calls");
            if (toolCalls.isArray()) {
                for (JsonNode tc : toolCalls) {
                    int idx = tc.path("index").asInt(0);
                    ToolCallAccum acc = toolAcc.computeIfAbsent(idx, i -> new ToolCallAccum());
                    if (tc.hasNonNull("id")) {
                        acc.id = tc.path("id").asText();
                    }
                    JsonNode fn = tc.path("function");
                    if (fn.hasNonNull("name") && !fn.path("name").asText().isEmpty()) {
                        acc.name = fn.path("name").asText();
                    }
                    if (fn.has("arguments") && !fn.path("arguments").isNull()) {
                        acc.args.append(fn.path("arguments").asText(""));
                    }
                }
            }

            java.util.List<UnifiedStreamChunk> out = new java.util.ArrayList<>();
            if (reasoning != null && !reasoning.isEmpty()) {
                out.add(UnifiedStreamChunk.builder().deltaReasoning(reasoning).build());
            }
            if (text != null && !text.isEmpty()) {
                out.add(UnifiedStreamChunk.builder().deltaText(text).build());
            }

            // finish_reason=tool_calls 时吐出完整 tool_use；有累积 tool 且流结束时也吐（容错）
            if (!toolAcc.isEmpty() && finishReason != null) {
                for (ToolCallAccum acc : toolAcc.values()) {
                    Object parsedArgs;
                    try {
                        parsedArgs = acc.args.length() == 0 ? Map.of()
                                : nodeToObject(objectMapper.readTree(acc.args.toString()));
                    } catch (Exception e) {
                        parsedArgs = acc.args.toString();
                    }
                    out.add(UnifiedStreamChunk.builder()
                            .toolUseDelta(UnifiedContent.builder().type("tool_use")
                                    .toolCallId(acc.id)
                                    .toolName(acc.name)
                                    .toolInput(parsedArgs)
                                    .build())
                            .build());
                }
                toolAcc.clear();
                if ("tool_calls".equals(finishReason) || "stop".equals(finishReason)) {
                    finishReason = "tool_calls";
                }
            }

            if (finishReason != null || usage != null) {
                out.add(UnifiedStreamChunk.builder()
                        .finishReason(finishReason)
                        .usage(usage)
                        .build());
            }
            return Flux.fromIterable(out);
        });
    }

    private static final class ToolCallAccum {
        String id;
        String name;
        final StringBuilder args = new StringBuilder();
    }

    /** IR chunk -> 客户端 SSE event. OpenAI chunk JSON + 末尾 [DONE]；含 tool_calls 增量. */
    @Override
    public Flux<ServerSentEvent<String>> encodeClientStream(Flux<UnifiedStreamChunk> chunks) {
        AtomicInteger toolIndex = new AtomicInteger(0);
        return chunks.map(c -> {
                    Map<String, Object> body = new LinkedHashMap<>();
                    body.put("id", "chatcmpl-" + Long.toHexString(System.nanoTime()));
                    body.put("object", "chat.completion.chunk");
                    body.put("created", System.currentTimeMillis() / 1000);
                    Map<String, Object> delta = new LinkedHashMap<>();
                    if (c.getDeltaText() != null) {
                        delta.put("content", c.getDeltaText());
                    }
                    // 推理内容用 reasoning_content（DeepSeek/Qwen 等事实标准），不并进 content
                    if (c.getDeltaReasoning() != null) {
                        delta.put("reasoning_content", c.getDeltaReasoning());
                    }
                    if (c.getToolUseDelta() != null) {
                        UnifiedContent tu = c.getToolUseDelta();
                        Map<String, Object> tc = new LinkedHashMap<>();
                        tc.put("index", toolIndex.getAndIncrement());
                        if (tu.getToolCallId() != null) {
                            tc.put("id", tu.getToolCallId());
                        }
                        tc.put("type", "function");
                        Map<String, Object> fn = new LinkedHashMap<>();
                        if (tu.getToolName() != null) {
                            fn.put("name", tu.getToolName());
                        }
                        fn.put("arguments", toJsonString(tu.getToolInput()));
                        tc.put("function", fn);
                        delta.put("tool_calls", List.of(tc));
                    }
                    Map<String, Object> choice = new LinkedHashMap<>();
                    choice.put("index", 0);
                    choice.put("delta", delta);
                    choice.put("finish_reason", c.getFinishReason() == null
                            ? null : mapFinishReasonToOpenAi(c.getFinishReason()));
                    body.put("choices", List.of(choice));
                    if (c.getUsage() != null) {
                        UnifiedUsage u = c.getUsage();
                        Map<String, Object> usage = new LinkedHashMap<>();
                        usage.put("prompt_tokens", u.getPromptTokens() == null ? 0 : u.getPromptTokens());
                        usage.put("completion_tokens", u.getCompletionTokens() == null ? 0 : u.getCompletionTokens());
                        usage.put("total_tokens", u.getTotalTokens() == null ? 0 : u.getTotalTokens());
                        body.put("usage", usage);
                    }
                    return ServerSentEvent.<String>builder().data(writeJson(body)).build();
                })
                .concatWith(Flux.just(ServerSentEvent.<String>builder().data("[DONE]").build()));
    }

    /** OpenAI tools[] -> IR tools. tools[].function{parameters} -> UnifiedTool{inputSchema}. */
    private List<UnifiedTool> parseTools(JsonNode toolsNode) {
        if (toolsNode == null || !toolsNode.isArray()) {
            return null;
        }
        List<UnifiedTool> tools = new ArrayList<>();
        for (JsonNode t : toolsNode) {
            JsonNode fn = t.path("function");
            tools.add(UnifiedTool.builder()
                    .name(fn.path("name").asText(null))
                    .description(fn.path("description").asText(null))
                    .inputSchema(nodeToObject(fn.path("parameters")))
                    .build());
        }
        return tools;
    }

    /** 解析 OpenAI arguments (JSON 字符串) -> 对象. 二次解析是 OpenAI 特有的坑. */
    private Object parseJsonArg(JsonNode node) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return null;
        }
        if (node.isTextual()) {
            try {
                // arguments 是 JSON 字符串, 先 readTree 再 convertValue 成 native 对象
                return nodeToObject(objectMapper.readTree(node.asText()));
            } catch (Exception e) {
                return node.asText();
            }
        }
        return nodeToObject(node);
    }

    /** JsonNode -> Java 对象 (供 IR toolInput/inputSchema 存). 用 convertValue 转 native 类型 (Map/List/String). */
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

    private static Map<String, Object> emptyObjectSchema() {
        return Map.of("type", "object", "properties", Map.of());
    }

    /** 取首个非空串；用于兼容各家推理字段命名。 */
    private static String firstNonBlank(String... values) {
        for (String v : values) {
            if (v != null && !v.isBlank()) {
                return v;
            }
        }
        return null;
    }

    /** 对象 -> OpenAI arguments JSON 字符串 (二次序列化). null/空 -> "{}". */
    private String toJsonString(Object obj) {
        if (obj == null) {
            return "{}";
        }
        try {
            if (obj instanceof JsonNode) {
                return objectMapper.writeValueAsString(obj);
            }
            return objectMapper.writeValueAsString(obj);
        } catch (Exception e) {
            return "{}";
        }
    }

    /** tool_result message 里找 tool_result content. */
    private UnifiedContent findToolResult(List<UnifiedContent> contents) {
        if (contents == null) {
            return null;
        }
        for (UnifiedContent c : contents) {
            if ("tool_result".equals(c.getType())) {
                return c;
            }
        }
        return null;
    }

    /** tool_result 的结果转字符串 (OpenAI tool message content). */
    private String resultAsString(UnifiedContent c) {
        if (c.getToolInput() == null) {
            return "";
        }
        if (c.getToolInput() instanceof String s) {
            return s;
        }
        return toJsonString(c.getToolInput());
    }

    /** 从 IR message contents 拼出文本 (W3 仅文本). */
    private String extractText(UnifiedMessage message) {
        if (message == null || message.getContents() == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (UnifiedContent c : message.getContents()) {
            if ("text".equals(c.getType()) && c.getText() != null) {
                sb.append(c.getText());
            }
        }
        return sb.toString();
    }

    /**
     * IR contents → OpenAI message content.
     * 仅文本：官方允许 string；含 image_url：必须 content parts 数组。
     */
    private Object toOpenAiContent(List<UnifiedContent> contents) {
        if (contents == null || contents.isEmpty()) {
            return "";
        }
        boolean hasImage = false;
        for (UnifiedContent c : contents) {
            if ("image_url".equals(c.getType()) && c.getImageUrl() != null && !c.getImageUrl().isBlank()) {
                hasImage = true;
                break;
            }
        }
        if (!hasImage) {
            StringBuilder sb = new StringBuilder();
            for (UnifiedContent c : contents) {
                if ("text".equals(c.getType()) && c.getText() != null) {
                    sb.append(c.getText());
                }
            }
            return sb.toString();
        }
        List<Map<String, Object>> parts = new ArrayList<>();
        for (UnifiedContent c : contents) {
            if ("text".equals(c.getType())) {
                Map<String, Object> part = new LinkedHashMap<>();
                part.put("type", "text");
                part.put("text", c.getText() == null ? "" : c.getText());
                parts.add(part);
            } else if ("image_url".equals(c.getType()) && c.getImageUrl() != null && !c.getImageUrl().isBlank()) {
                Map<String, Object> part = new LinkedHashMap<>();
                part.put("type", "image_url");
                part.put("image_url", Map.of("url", c.getImageUrl()));
                parts.add(part);
            }
        }
        return parts;
    }

    /** 官方 tool_choice：string 或 {type,function.name} / {type:none|auto|required} → IR 字符串语义. */
    private String parseToolChoice(JsonNode node) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return null;
        }
        if (node.isTextual()) {
            String t = node.asText();
            return t.isBlank() ? null : t;
        }
        if (!node.isObject()) {
            return null;
        }
        String type = node.path("type").asText("");
        return switch (type) {
            case "none", "auto", "required" -> type;
            case "function" -> {
                String name = node.path("function").path("name").asText(null);
                yield (name == null || name.isBlank()) ? null : name;
            }
            case "allowed_tools" -> "auto";
            default -> null;
        };
    }

    /** 官方 finish_reason → IR：content_filter→safety；function_call(deprecated)→tool_calls. */
    private String mapFinishReasonFromOpenAi(String finishReason) {
        if (finishReason == null) {
            return null;
        }
        return switch (finishReason) {
            case "content_filter" -> "safety";
            case "function_call" -> "tool_calls";
            default -> finishReason;
        };
    }

    /** IR finishReason → 官方 Chat finish_reason. */
    private String mapFinishReasonToOpenAi(String finishReason) {
        if (finishReason == null) {
            return "stop";
        }
        return switch (finishReason) {
            case "safety" -> "content_filter";
            default -> finishReason;
        };
    }

    private String writeJson(Map<String, Object> body) {
        try {
            return objectMapper.writeValueAsString(body);
        } catch (Exception e) {
            throw new IllegalArgumentException("failed to encode: " + e.getMessage(), e);
        }
    }

    private JsonNode readTree(String raw) {
        try {
            return objectMapper.readTree(raw);
        } catch (Exception e) {
            throw new IllegalArgumentException("invalid json: " + e.getMessage(), e);
        }
    }
}
