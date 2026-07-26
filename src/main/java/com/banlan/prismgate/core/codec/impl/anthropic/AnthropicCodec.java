package com.banlan.prismgate.core.codec.impl.anthropic;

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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Anthropic Messages 编解码.
 * W3 实现: encode(IR -> Anthropic body) + decodeUpstream(Anthropic 响应 -> IR).
 * decode/encodeClient (Anthropic 做入口时用) 留 W4 A->O 反向时补.
 *
 * 关键差异 (DESIGN.md 6.2):
 *   - system: OpenAI 在 messages[role=system], Anthropic 顶层 system 字段. encode 时抽出.
 *   - max_tokens: Anthropic 必填, IR null 时使用网关默认 32000.
 *   - content: OpenAI string -> Anthropic [{"type":"text","text":...}] blocks.
 *   - stop_reason: end_turn->stop, max_tokens->length, tool_use->tool_calls, stop_sequence->stop.
 *   - usage: input_tokens/output_tokens, total = input+output (Anthropic 不返 total).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class AnthropicCodec implements RequestCodec, ResponseCodec, StreamCodec {

    public static final String PROTOCOL = "ANTHROPIC";
    private static final String ANTHROPIC_VERSION = "2023-06-01";
    private static final int DEFAULT_MAX_TOKENS = 32000;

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
        // W6: tools（缺 name 的丢弃；缺 input_schema 时补空 object schema）
        if (req.getTools() != null && !req.getTools().isEmpty()) {
            List<Map<String, Object>> tools = new ArrayList<>();
            for (UnifiedTool t : req.getTools()) {
                if (t.getName() == null || t.getName().isBlank()) {
                    continue;
                }
                Map<String, Object> tool = new LinkedHashMap<>();
                tool.put("name", t.getName());
                if (t.getDescription() != null) {
                    tool.put("description", t.getDescription());
                }
                tool.put("input_schema", t.getInputSchema() != null
                        ? t.getInputSchema() : emptyObjectSchema());
                tools.add(tool);
            }
            if (!tools.isEmpty()) {
                body.put("tools", tools);
            }
        }
        // OpenAI 系 tool_choice 是字符串 ("auto"/"none"/"required")；Anthropic 必须是对象 {"type":...}
        Object anthropicToolChoice = toAnthropicToolChoice(req.getToolChoice());
        if (anthropicToolChoice != null) {
            body.put("tool_choice", anthropicToolChoice);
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
            int cacheReadTokens = u.path("cache_read_input_tokens").asInt(0);
            int cacheWriteTokens = u.path("cache_creation_input_tokens").asInt(0);
            int outputTokens = u.path("output_tokens").asInt(0);
            usage = UnifiedUsage.builder()
                    .promptTokens(inputTokens + cacheReadTokens + cacheWriteTokens)
                    .completionTokens(outputTokens)
                    .totalTokens(inputTokens + cacheReadTokens + cacheWriteTokens + outputTokens)
                    .cacheReadTokens(cacheReadTokens)
                    .cacheWriteTokens(cacheWriteTokens)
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
        return decode(readTree(rawBody));
    }

    @Override
    public UnifiedChatRequest decode(JsonNode root) {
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
                    } else if ("image".equals(type)) {
                        UnifiedContent image = parseAnthropicImageBlock(block);
                        if (image != null) {
                            contents.add(image);
                        }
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
        String toolChoice = parseAnthropicToolChoice(root.get("tool_choice"));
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
            int cacheReadTokens = u.getCacheReadTokens() == null ? 0 : u.getCacheReadTokens();
            int cacheWriteTokens = u.getCacheWriteTokens() == null ? 0 : u.getCacheWriteTokens();
            int promptTokens = u.getPromptTokens() == null ? 0 : u.getPromptTokens();
            usage.put("input_tokens", Math.max(0, promptTokens - cacheReadTokens - cacheWriteTokens));
            usage.put("cache_read_input_tokens", cacheReadTokens);
            usage.put("cache_creation_input_tokens", cacheWriteTokens);
            usage.put("output_tokens", u.getCompletionTokens() == null ? 0 : u.getCompletionTokens());
            body.put("usage", usage);
        }
        return body;
    }

    // ===== StreamCodec =====

    @Override
    public Flux<UnifiedStreamChunk> decodeUpstreamStream(Flux<ServerSentEvent<String>> upstream) {
        Map<Integer, ToolStreamState> tools = new HashMap<>();
        AtomicReference<Integer> inputTokens = new AtomicReference<>(0);
        AtomicReference<Integer> cacheReadTokens = new AtomicReference<>(0);
        AtomicReference<Integer> cacheWriteTokens = new AtomicReference<>(0);
        return upstream.mapNotNull(sse -> {
            String data = sse.data();
            if (data == null || data.isBlank()) {
                return null;
            }
            JsonNode root = readTree(data);
            String type = root.path("type").asText(sse.event());
            switch (type) {
                case "message_start":
                    // 标准 Anthropic 在 message_start 带 input；部分中转站此处 usage 为空，延后到 message_delta
                    captureAnthropicInputUsage(root.path("message").path("usage"),
                            inputTokens, cacheReadTokens, cacheWriteTokens);
                    return null;
                case "content_block_start":
                    JsonNode block = root.path("content_block");
                    if ("tool_use".equals(block.path("type").asText())) {
                        tools.put(root.path("index").asInt(), new ToolStreamState(
                                block.path("id").asText(null), block.path("name").asText(null), new StringBuilder()));
                    }
                    return null;
                case "content_block_delta":
                    JsonNode delta = root.path("delta");
                    if ("text_delta".equals(delta.path("type").asText())) {
                        String text = delta.path("text").asText("");
                        return text.isEmpty() ? null : UnifiedStreamChunk.builder().deltaText(text).build();
                    }
                    // 扩展思考：thinking_delta 走独立通道，不能并进正文
                    if ("thinking_delta".equals(delta.path("type").asText())) {
                        String thinking = delta.path("thinking").asText("");
                        return thinking.isEmpty() ? null
                                : UnifiedStreamChunk.builder().deltaReasoning(thinking).build();
                    }
                    if ("input_json_delta".equals(delta.path("type").asText())) {
                        ToolStreamState state = tools.get(root.path("index").asInt());
                        if (state != null) {
                            state.input().append(delta.path("partial_json").asText(""));
                        }
                    }
                    return null;
                case "content_block_stop":
                    ToolStreamState state = tools.remove(root.path("index").asInt());
                    if (state == null) {
                        return null;
                    }
                    return UnifiedStreamChunk.builder()
                            .toolUseDelta(UnifiedContent.builder().type("tool_use")
                                    .toolCallId(state.id()).toolName(state.name())
                                    .toolInput(parseStreamToolInput(state.input().toString())).build())
                            .build();
                case "message_delta":
                    JsonNode endUsage = root.path("usage");
                    // LongCat 等：message_start.usage={}，input_tokens 出现在 message_delta.usage
                    captureAnthropicInputUsage(endUsage, inputTokens, cacheReadTokens, cacheWriteTokens);
                    int outputTokens = firstPositiveInt(endUsage, "output_tokens", "completion_tokens");
                    int prompt = Objects.requireNonNullElse(inputTokens.get(), 0)
                            + Objects.requireNonNullElse(cacheReadTokens.get(), 0)
                            + Objects.requireNonNullElse(cacheWriteTokens.get(), 0);
                    return UnifiedStreamChunk.builder()
                            .finishReason(mapStopReason(root.path("delta").path("stop_reason").asText(null)))
                            .usage(UnifiedUsage.builder()
                                    .promptTokens(prompt)
                                    .completionTokens(outputTokens)
                                    .totalTokens(prompt + outputTokens)
                                    .cacheReadTokens(Objects.requireNonNullElse(cacheReadTokens.get(), 0))
                                    .cacheWriteTokens(Objects.requireNonNullElse(cacheWriteTokens.get(), 0))
                                    .build())
                            .build();
                default:
                    return null;
            }
        });
    }

    /**
     * 从 Anthropic 风格 usage 节点抓取 input/cache 字段。
     * 兼容：标准 input_tokens、OpenAI 风格 prompt_tokens、以及 message_start 空 usage / message_delta 补全。
     * 仅当字段存在时覆盖，避免把已有值清零。
     */
    private static void captureAnthropicInputUsage(JsonNode usage,
                                                   AtomicReference<Integer> inputTokens,
                                                   AtomicReference<Integer> cacheReadTokens,
                                                   AtomicReference<Integer> cacheWriteTokens) {
        if (usage == null || usage.isMissingNode() || usage.isNull() || !usage.isObject()) {
            return;
        }
        if (usage.has("input_tokens") && !usage.get("input_tokens").isNull()) {
            inputTokens.set(usage.path("input_tokens").asInt(0));
        } else if (usage.has("prompt_tokens") && !usage.get("prompt_tokens").isNull()) {
            inputTokens.set(usage.path("prompt_tokens").asInt(0));
        }
        if (usage.has("cache_read_input_tokens") && !usage.get("cache_read_input_tokens").isNull()) {
            cacheReadTokens.set(usage.path("cache_read_input_tokens").asInt(0));
        } else if (usage.has("cache_read_tokens") && !usage.get("cache_read_tokens").isNull()) {
            cacheReadTokens.set(usage.path("cache_read_tokens").asInt(0));
        }
        if (usage.has("cache_creation_input_tokens") && !usage.get("cache_creation_input_tokens").isNull()) {
            cacheWriteTokens.set(usage.path("cache_creation_input_tokens").asInt(0));
        } else if (usage.has("cache_write_tokens") && !usage.get("cache_write_tokens").isNull()) {
            cacheWriteTokens.set(usage.path("cache_write_tokens").asInt(0));
        }
    }

    private static int firstPositiveInt(JsonNode node, String... fields) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return 0;
        }
        for (String field : fields) {
            if (node.has(field) && !node.get(field).isNull()) {
                int v = node.path(field).asInt(0);
                if (v > 0) {
                    return v;
                }
            }
        }
        for (String field : fields) {
            if (node.has(field) && !node.get(field).isNull()) {
                return node.path(field).asInt(0);
            }
        }
        return 0;
    }

    @Override
    public Flux<ServerSentEvent<String>> encodeClientStream(Flux<UnifiedStreamChunk> chunks) {
        String messageId = "msg_" + Long.toHexString(System.nanoTime());
        AtomicInteger nextIndex = new AtomicInteger(0);
        AtomicReference<Integer> openTextIndex = new AtomicReference<>();
        AtomicReference<Integer> openThinkingIndex = new AtomicReference<>();
        AtomicReference<String> finishReason = new AtomicReference<>("stop");
        AtomicReference<UnifiedUsage> usage = new AtomicReference<>();

        Flux<ServerSentEvent<String>> prefix = Flux.just(sse("message_start", messageStart(messageId)));
        Flux<ServerSentEvent<String>> body = chunks.concatMap(chunk -> {
            List<ServerSentEvent<String>> events = new ArrayList<>();
            // thinking 块必须排在 text 之前；不带 signature_delta（跨协议无法伪造官方签名）
            if (chunk.getDeltaReasoning() != null && !chunk.getDeltaReasoning().isEmpty()) {
                Integer index = openThinkingIndex.get();
                if (index == null) {
                    index = nextIndex.getAndIncrement();
                    openThinkingIndex.set(index);
                    events.add(sse("content_block_start", thinkingBlockStart(index)));
                }
                events.add(sse("content_block_delta", thinkingBlockDelta(index, chunk.getDeltaReasoning())));
            }
            if (chunk.getDeltaText() != null && !chunk.getDeltaText().isEmpty()) {
                closeTextBlock(events, openThinkingIndex);
                Integer index = openTextIndex.get();
                if (index == null) {
                    index = nextIndex.getAndIncrement();
                    openTextIndex.set(index);
                    events.add(sse("content_block_start", textBlockStart(index)));
                }
                events.add(sse("content_block_delta", textBlockDelta(index, chunk.getDeltaText())));
            }
            if (chunk.getToolUseDelta() != null) {
                closeTextBlock(events, openThinkingIndex);
                closeTextBlock(events, openTextIndex);
                int index = nextIndex.getAndIncrement();
                UnifiedContent tool = chunk.getToolUseDelta();
                events.add(sse("content_block_start", toolBlockStart(index, tool)));
                events.add(sse("content_block_delta", toolBlockDelta(index, tool.getToolInput())));
                events.add(sse("content_block_stop", contentBlockStop(index)));
            }
            if (chunk.getFinishReason() != null) {
                finishReason.set(chunk.getFinishReason());
            }
            if (chunk.getUsage() != null) {
                usage.set(chunk.getUsage());
            }
            return Flux.fromIterable(events);
        });
        Flux<ServerSentEvent<String>> suffix = Flux.defer(() -> {
            List<ServerSentEvent<String>> events = new ArrayList<>();
            closeTextBlock(events, openThinkingIndex);
            closeTextBlock(events, openTextIndex);
            events.add(sse("message_delta", messageDelta(finishReason.get(), usage.get())));
            events.add(sse("message_stop", Map.of("type", "message_stop")));
            return Flux.fromIterable(events);
        });
        return prefix.concatWith(body).concatWith(suffix);
    }

    private void closeTextBlock(List<ServerSentEvent<String>> events, AtomicReference<Integer> openTextIndex) {
        Integer index = openTextIndex.getAndSet(null);
        if (index != null) {
            events.add(sse("content_block_stop", contentBlockStop(index)));
        }
    }

    private ServerSentEvent<String> sse(String event, Map<String, Object> body) {
        return ServerSentEvent.<String>builder().event(event).data(writeJson(body)).build();
    }

    private Map<String, Object> messageStart(String messageId) {
        Map<String, Object> message = new LinkedHashMap<>();
        message.put("id", messageId);
        message.put("type", "message");
        message.put("role", "assistant");
        message.put("model", "claude");
        message.put("content", List.of());
        message.put("stop_reason", null);
        message.put("stop_sequence", null);
        message.put("usage", Map.of("input_tokens", 0, "output_tokens", 0));
        return Map.of("type", "message_start", "message", message);
    }

    private Map<String, Object> textBlockStart(int index) {
        return Map.of("type", "content_block_start", "index", index,
                "content_block", Map.of("type", "text", "text", ""));
    }

    private Map<String, Object> textBlockDelta(int index, String text) {
        return Map.of("type", "content_block_delta", "index", index,
                "delta", Map.of("type", "text_delta", "text", text));
    }

    private Map<String, Object> thinkingBlockStart(int index) {
        return Map.of("type", "content_block_start", "index", index,
                "content_block", Map.of("type", "thinking", "thinking", ""));
    }

    private Map<String, Object> thinkingBlockDelta(int index, String thinking) {
        return Map.of("type", "content_block_delta", "index", index,
                "delta", Map.of("type", "thinking_delta", "thinking", thinking));
    }

    private Map<String, Object> toolBlockStart(int index, UnifiedContent tool) {
        Map<String, Object> block = new LinkedHashMap<>();
        block.put("type", "tool_use");
        block.put("id", tool.getToolCallId());
        block.put("name", tool.getToolName());
        block.put("input", Map.of());
        return Map.of("type", "content_block_start", "index", index, "content_block", block);
    }

    private Map<String, Object> toolBlockDelta(int index, Object input) {
        return Map.of("type", "content_block_delta", "index", index,
                "delta", Map.of("type", "input_json_delta", "partial_json", writeJsonValue(input)));
    }

    private Map<String, Object> contentBlockStop(int index) {
        return Map.of("type", "content_block_stop", "index", index);
    }

    private Map<String, Object> messageDelta(String finishReason, UnifiedUsage usage) {
        Map<String, Object> delta = new LinkedHashMap<>();
        delta.put("stop_reason", mapFinishReasonToAnthropic(finishReason));
        delta.put("stop_sequence", null);
        int outputTokens = usage == null || usage.getCompletionTokens() == null ? 0 : usage.getCompletionTokens();
        int cacheReadTokens = usage == null || usage.getCacheReadTokens() == null ? 0 : usage.getCacheReadTokens();
        int cacheWriteTokens = usage == null || usage.getCacheWriteTokens() == null ? 0 : usage.getCacheWriteTokens();
        return Map.of("type", "message_delta", "delta", delta,
                "usage", Map.of("output_tokens", outputTokens,
                        "cache_read_input_tokens", cacheReadTokens,
                        "cache_creation_input_tokens", cacheWriteTokens));
    }

    private Object parseStreamToolInput(String input) {
        String json = input == null || input.isBlank() ? "{}" : input;
        return nodeToObject(readTree(json));
    }

    private String writeJsonValue(Object value) {
        try {
            return objectMapper.writeValueAsString(value == null ? Map.of() : value);
        } catch (Exception e) {
            return "{}";
        }
    }

    private record ToolStreamState(String id, String name, StringBuilder input) {}
    /** Anthropic max_tokens 必填: IR 有值用之, 否则使用网关默认值. */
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

    /** IR messages -> Anthropic messages (跳过 system；role=tool → user，因官方无 tool role). */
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
            // 官方 Messages：tool_result 落在 user content blocks，无 role=tool
            String role = "tool".equals(m.getRole()) ? "user" : m.getRole();
            msg.put("role", role);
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
                Map<String, Object> b = new LinkedHashMap<>();
                b.put("type", "tool_use");
                b.put("id", c.getToolCallId());
                b.put("name", c.getToolName());
                b.put("input", c.getToolInput() == null ? Map.of() : c.getToolInput());
                blocks.add(b);
            } else if ("tool_result".equals(c.getType())) {
                Map<String, Object> b = new LinkedHashMap<>();
                b.put("type", "tool_result");
                b.put("tool_use_id", c.getToolCallId());
                b.put("content", c.getToolInput() == null ? "" : c.getToolInput());
                blocks.add(b);
            } else if ("image_url".equals(c.getType()) && c.getImageUrl() != null && !c.getImageUrl().isBlank()) {
                Map<String, Object> imageBlock = toAnthropicImageBlock(c.getImageUrl());
                if (imageBlock != null) {
                    blocks.add(imageBlock);
                }
            }
        }
        return blocks;
    }

    /** 官方 image source → IR image_url（url 或 data URI）. */
    private UnifiedContent parseAnthropicImageBlock(JsonNode block) {
        JsonNode source = block.path("source");
        if (source.isMissingNode() || source.isNull()) {
            return null;
        }
        String stype = source.path("type").asText("");
        if ("url".equals(stype)) {
            String url = source.path("url").asText(null);
            if (url == null || url.isBlank()) {
                return null;
            }
            return UnifiedContent.builder().type("image_url").imageUrl(url).build();
        }
        if ("base64".equals(stype)) {
            String media = source.path("media_type").asText("image/png");
            String data = source.path("data").asText("");
            if (data.isEmpty()) {
                return null;
            }
            return UnifiedContent.builder().type("image_url")
                    .imageUrl("data:" + media + ";base64," + data).build();
        }
        return null;
    }

    /** 官方 image block：url source 或 base64 data URI. */
    private Map<String, Object> toAnthropicImageBlock(String imageUrl) {
        Map<String, Object> block = new LinkedHashMap<>();
        block.put("type", "image");
        Map<String, Object> source = new LinkedHashMap<>();
        if (imageUrl.startsWith("data:") && imageUrl.contains(";base64,")) {
            int comma = imageUrl.indexOf(',');
            String meta = imageUrl.substring(5, comma); // image/png;base64
            String data = imageUrl.substring(comma + 1);
            String mediaType = meta.contains(";") ? meta.substring(0, meta.indexOf(';')) : meta;
            if (mediaType.isBlank()) {
                mediaType = "image/png";
            }
            source.put("type", "base64");
            source.put("media_type", mediaType);
            source.put("data", data);
        } else {
            source.put("type", "url");
            source.put("url", imageUrl);
        }
        block.put("source", source);
        return block;
    }

    /** 官方 tool_choice 对象或字符串 → IR 字符串语义. */
    private String parseAnthropicToolChoice(JsonNode node) {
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
            case "auto", "none" -> type;
            case "any" -> "required";
            case "tool" -> {
                String name = node.path("name").asText(null);
                yield (name == null || name.isBlank()) ? null : name;
            }
            default -> null;
        };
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
            case "content_filter", "safety" -> "end_turn";
            default -> "end_turn";
        };
    }

    /**
     * OpenAI 风格 tool_choice 字符串 -> Anthropic 对象.
     * auto/none/required/any -> {"type":...}；已是 JSON 对象串则透传解析结果；其它非空串当 function 名.
     */
    private Object toAnthropicToolChoice(String toolChoice) {
        if (toolChoice == null || toolChoice.isBlank()) {
            return null;
        }
        String v = toolChoice.trim();
        if (v.startsWith("{")) {
            try {
                return objectMapper.readValue(v, Object.class);
            } catch (Exception ignored) {
                // fall through
            }
        }
        return switch (v.toLowerCase()) {
            case "auto" -> Map.of("type", "auto");
            case "none" -> Map.of("type", "none");
            case "required", "any" -> Map.of("type", "any");
            default -> {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("type", "tool");
                m.put("name", v);
                yield m;
            }
        };
    }

    private static Map<String, Object> emptyObjectSchema() {
        return Map.of("type", "object", "properties", Map.of());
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
