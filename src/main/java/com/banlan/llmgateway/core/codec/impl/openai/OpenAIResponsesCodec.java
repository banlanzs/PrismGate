package com.banlan.llmgateway.core.codec.impl.openai;

import com.banlan.llmgateway.core.codec.RequestCodec;
import com.banlan.llmgateway.core.codec.ResponseCodec;
import com.banlan.llmgateway.core.codec.StreamCodec;
import com.banlan.llmgateway.core.ir.UnifiedChatRequest;
import com.banlan.llmgateway.core.ir.UnifiedChatResponse;
import com.banlan.llmgateway.core.ir.UnifiedContent;
import com.banlan.llmgateway.core.ir.UnifiedGenerationConfig;
import com.banlan.llmgateway.core.ir.UnifiedMessage;
import com.banlan.llmgateway.core.ir.UnifiedStreamChunk;
import com.banlan.llmgateway.core.ir.UnifiedTool;
import com.banlan.llmgateway.core.ir.UnifiedUsage;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * OpenAI Responses 编解码 (/v1/responses).
 * W10.1 实现: 非流式 decode/encode/decodeUpstream/encodeClient.
 * W10.2 实现: 流式 StreamCodec (decodeUpstreamStream + encodeClientStream).
 *
 * Responses 流式与 Chat 关键差异:
 *  - 事件驱动 SSE (event:response.xxx + data:{type:...}) vs Chat 的 data-only chunk
 *  - 生命周期事件: response.created -> output_item.added -> content_part.added ->
 *    output_text.delta(多次) -> output_text.done -> content_part.done ->
 *    output_item.done -> response.completed
 *  - 工具调用: function_call_arguments.delta(多次) + .done, function_call item 在 output
 *  - 无 [DONE] 约定 (response.completed 即终点, 不补 [DONE])
 *  - reasoning item 跨协议无对应物, IR 链路跳过 (透传保留)
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OpenAIResponsesCodec implements RequestCodec, ResponseCodec, StreamCodec {

    public static final String PROTOCOL = "OPENAI_RESPONSES";

    private final ObjectMapper objectMapper;

    @Override
    public String protocol() {
        return PROTOCOL;
    }

    /** 入口: Responses body -> IR. input(string|array)->messages, instructions->system, tools 扁平. */
    @Override
    public UnifiedChatRequest decode(String rawBody) {
        JsonNode root = readTree(rawBody);
        String model = root.path("model").asText(null);
        List<UnifiedMessage> messages = new ArrayList<>();

        // instructions -> system message
        String instructions = root.path("instructions").asText(null);
        if (instructions != null && !instructions.isEmpty()) {
            messages.add(UnifiedMessage.builder().role("system")
                    .contents(List.of(UnifiedContent.builder().type("text").text(instructions).build()))
                    .build());
        }

        // input: string 或 array
        JsonNode input = root.path("input");
        if (input.isTextual()) {
            messages.add(UnifiedMessage.builder().role("user")
                    .contents(List.of(UnifiedContent.builder().type("text").text(input.asText()).build()))
                    .build());
        } else if (input.isArray()) {
            for (JsonNode item : input) {
                String type = item.path("type").asText("");
                if (type.isEmpty() || "message".equals(type)) {
                    // EasyInputMessage (无 type) 或结构化 message (type=message)
                    messages.add(parseInputMessage(item));
                } else if ("function_call".equals(type)) {
                    // assistant 历史调用 -> tool_use
                    messages.add(UnifiedMessage.builder().role("assistant")
                            .contents(List.of(UnifiedContent.builder().type("tool_use")
                                    .toolCallId(item.path("call_id").asText(null))
                                    .toolName(item.path("name").asText(null))
                                    .toolInput(parseJsonArg(item.path("arguments")))
                                    .build()))
                            .build());
                } else if ("function_call_output".equals(type)) {
                    // tool 结果 -> tool_result (role="tool" 与 OpenAIChatCodec decode role:tool 一致)
                    messages.add(UnifiedMessage.builder().role("tool")
                            .contents(List.of(UnifiedContent.builder().type("tool_result")
                                    .toolCallId(item.path("call_id").asText(null))
                                    .toolInput(parseJsonArg(item.path("output")))
                                    .build()))
                            .build());
                }
                // reasoning 等 item 跳过
            }
        }

        UnifiedGenerationConfig config = parseConfig(root);
        boolean stream = root.path("stream").asBoolean(false);
        List<UnifiedTool> tools = parseTools(root.path("tools"));
        String toolChoice = root.path("tool_choice").isTextual() ? root.path("tool_choice").asText() : null;
        return UnifiedChatRequest.builder()
                .model(model).messages(messages).config(config).stream(stream)
                .tools(tools).toolChoice(toolChoice).build();
    }

    /** 出口: IR -> Responses body. system->instructions, messages->input array, tools 扁平, max_tokens->max_output_tokens. */
    @Override
    public String encode(UnifiedChatRequest req) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("model", req.getModel());

        // system -> instructions
        String instructions = extractSystem(req.getMessages());
        if (instructions != null && !instructions.isEmpty()) {
            body.put("instructions", instructions);
        }

        // messages -> input array
        List<Object> input = new ArrayList<>();
        if (req.getMessages() != null) {
            for (UnifiedMessage m : req.getMessages()) {
                if ("system".equals(m.getRole())) {
                    continue; // 已抽到 instructions
                }
                if (m.getContents() == null) {
                    continue;
                }
                // 分离 text / tool_use / tool_result
                List<UnifiedContent> textContents = new ArrayList<>();
                List<UnifiedContent> toolUses = new ArrayList<>();
                UnifiedContent toolResult = null;
                for (UnifiedContent c : m.getContents()) {
                    switch (c.getType()) {
                        case "tool_use" -> toolUses.add(c);
                        case "tool_result" -> toolResult = c;
                        default -> textContents.add(c);
                    }
                }

                if (toolResult != null) {
                    // function_call_output item
                    Map<String, Object> item = new LinkedHashMap<>();
                    item.put("type", "function_call_output");
                    item.put("call_id", toolResult.getToolCallId());
                    item.put("output", resultAsString(toolResult));
                    input.add(item);
                } else {
                    // message item (text) - EasyInputMessage 形式 {role, content: string}
                    if (!textContents.isEmpty()) {
                        Map<String, Object> item = new LinkedHashMap<>();
                        item.put("role", m.getRole());
                        item.put("content", toContentString(textContents));
                        input.add(item);
                    }
                    // function_call items (assistant tool_use)
                    for (UnifiedContent tu : toolUses) {
                        Map<String, Object> item = new LinkedHashMap<>();
                        item.put("type", "function_call");
                        item.put("call_id", tu.getToolCallId());
                        item.put("name", tu.getToolName());
                        item.put("arguments", toJsonString(tu.getToolInput()));
                        input.add(item);
                    }
                }
            }
        }
        body.put("input", input);

        // tools 扁平结构 (name 在顶层, 不在 function.name)
        if (req.getTools() != null && !req.getTools().isEmpty()) {
            List<Object> tools = new ArrayList<>();
            for (UnifiedTool t : req.getTools()) {
                Map<String, Object> tool = new LinkedHashMap<>();
                tool.put("type", "function");
                tool.put("name", t.getName());
                if (t.getDescription() != null) {
                    tool.put("description", t.getDescription());
                }
                if (t.getInputSchema() != null) {
                    tool.put("parameters", t.getInputSchema());
                }
                tools.add(tool);
            }
            body.put("tools", tools);
        }
        if (req.getToolChoice() != null) {
            body.put("tool_choice", req.getToolChoice());
        }

        if (req.getConfig() != null) {
            if (req.getConfig().getTemperature() != null) {
                body.put("temperature", req.getConfig().getTemperature());
            }
            if (req.getConfig().getMaxTokens() != null) {
                body.put("max_output_tokens", req.getConfig().getMaxTokens());
            }
            if (req.getConfig().getTopP() != null) {
                body.put("top_p", req.getConfig().getTopP());
            }
        }
        if (req.isStream()) {
            body.put("stream", true);
        }
        return writeJson(body);
    }

    /** 出口响应: Responses 上游响应 -> IR. output[] 遍历, message->text, function_call->tool_use, reasoning 跳过. */
    @Override
    public UnifiedChatResponse decodeUpstream(String raw) {
        JsonNode root = readTree(raw);
        List<UnifiedContent> contents = new ArrayList<>();
        boolean hasFunctionCall = false;

        for (JsonNode item : root.path("output")) {
            String type = item.path("type").asText();
            if ("message".equals(type)) {
                for (JsonNode part : item.path("content")) {
                    String ptype = part.path("type").asText();
                    if ("output_text".equals(ptype)) {
                        String text = part.path("text").asText("");
                        if (!text.isEmpty()) {
                            contents.add(UnifiedContent.builder().type("text").text(text).build());
                        }
                    }
                }
            } else if ("function_call".equals(type)) {
                hasFunctionCall = true;
                contents.add(UnifiedContent.builder().type("tool_use")
                        .toolCallId(item.path("call_id").asText(null))
                        .toolName(item.path("name").asText(null))
                        .toolInput(parseJsonArg(item.path("arguments")))
                        .build());
            }
            // reasoning 跳过 (跨协议无对应物)
        }

        UnifiedMessage msg = UnifiedMessage.builder().role("assistant").contents(contents).build();
        String status = root.path("status").asText("completed");
        String finishReason = mapStatus(status, hasFunctionCall);

        UnifiedUsage usage = null;
        JsonNode u = root.path("usage");
        if (!u.isMissingNode() && !u.isNull()) {
            usage = UnifiedUsage.builder()
                    .promptTokens(u.path("input_tokens").asInt(0))
                    .completionTokens(u.path("output_tokens").asInt(0))
                    .totalTokens(u.path("total_tokens").asInt(0))
                    .cacheReadTokens(u.path("input_tokens_details").path("cached_tokens").asInt(0))
                    .cacheWriteTokens(0)
                    .build();
        }
        return UnifiedChatResponse.builder()
                .message(msg).finishReason(finishReason).usage(usage).build();
    }

    /** 入口响应: IR -> Responses 响应对象. text->output message item, tool_use->function_call item. */
    @Override
    public Object encodeClient(UnifiedChatResponse resp) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("id", "resp_" + Long.toHexString(System.nanoTime()));
        body.put("object", "response");
        body.put("created_at", System.currentTimeMillis() / 1000);
        body.put("status", mapFinishReasonToStatus(resp.getFinishReason()));

        List<Object> output = new ArrayList<>();
        if (resp.getMessage() != null && resp.getMessage().getContents() != null) {
            // text -> message item
            String text = extractText(resp.getMessage());
            if (!text.isEmpty()) {
                Map<String, Object> msgItem = new LinkedHashMap<>();
                msgItem.put("type", "message");
                msgItem.put("id", "msg_" + Long.toHexString(System.nanoTime()));
                msgItem.put("role", "assistant");
                msgItem.put("status", "completed");
                Map<String, Object> part = new LinkedHashMap<>();
                part.put("type", "output_text");
                part.put("text", text);
                part.put("annotations", List.of());
                msgItem.put("content", List.of(part));
                output.add(msgItem);
            }
            // tool_use -> function_call items
            for (UnifiedContent c : resp.getMessage().getContents()) {
                if ("tool_use".equals(c.getType())) {
                    Map<String, Object> fc = new LinkedHashMap<>();
                    fc.put("type", "function_call");
                    fc.put("id", "fc_" + Long.toHexString(System.nanoTime()));
                    fc.put("call_id", c.getToolCallId());
                    fc.put("name", c.getToolName());
                    fc.put("arguments", toJsonString(c.getToolInput()));
                    output.add(fc);
                }
            }
        }
        body.put("output", output);

        if (resp.getUsage() != null) {
            UnifiedUsage u = resp.getUsage();
            Map<String, Object> usage = new LinkedHashMap<>();
            usage.put("input_tokens", u.getPromptTokens() == null ? 0 : u.getPromptTokens());
            usage.put("output_tokens", u.getCompletionTokens() == null ? 0 : u.getCompletionTokens());
            usage.put("total_tokens", u.getTotalTokens() == null ? 0 : u.getTotalTokens());
            usage.put("input_tokens_details", Map.of("cached_tokens", u.getCacheReadTokens() == null ? 0 : u.getCacheReadTokens()));
            body.put("usage", usage);
        }
        return body;
    }

    // ===== StreamCodec (W10.2) =====

    /**
     * 上游 Responses SSE 事件 -> IR chunks.
     * 监听: response.output_text.delta(文本增量), response.function_call_arguments.delta(累积, .done 发 tool_use),
     *       response.completed(终止 + usage).
     * 无 [DONE] 约定, response.completed 即终点.
     */
    @Override
    public Flux<UnifiedStreamChunk> decodeUpstreamStream(Flux<ServerSentEvent<String>> upstream) {
        // 累积工具调用 arguments 字符串 (OpenAI arguments 是 JSON 字符串, 增量拼装)
        StringBuilder toolArgs = new StringBuilder();
        String[] toolCallId = {null};
        String[] toolName = {null};
        return upstream.mapNotNull(sse -> {
            String data = sse.data();
            if (data == null || "[DONE]".equals(data)) {
                return null;
            }
            JsonNode root = readTree(data);
            String type = root.path("type").asText("");
            switch (type) {
                case "response.output_text.delta":
                    String delta = root.path("delta").asText("");
                    if (!delta.isEmpty()) {
                        return UnifiedStreamChunk.builder().deltaText(delta).build();
                    }
                    return null;
                case "response.function_call_arguments.delta":
                    toolArgs.append(root.path("delta").asText(""));
                    return null;
                case "response.function_call_arguments.done":
                    // 工具调用完成, 发 tool_use (arguments 二次解析)
                    Object parsedArgs;
                    try {
                        parsedArgs = parseJsonArg(objectMapper.readTree(toolArgs.toString()));
                    } catch (Exception e) {
                        parsedArgs = toolArgs.toString();
                    }
                    return UnifiedStreamChunk.builder()
                            .toolUseDelta(UnifiedContent.builder().type("tool_use")
                                    .toolCallId(toolCallId[0])
                                    .toolName(toolName[0])
                                    .toolInput(parsedArgs)
                                    .build())
                            .build();
                case "response.output_item.added":
                    // 记录 function_call item 的 id/name (供 arguments.done 用)
                    JsonNode item = root.path("item");
                    if ("function_call".equals(item.path("type").asText())) {
                        toolCallId[0] = item.path("call_id").asText(null);
                        if (toolCallId[0] == null) {
                            toolCallId[0] = item.path("id").asText(null);
                        }
                        toolName[0] = item.path("name").asText(null);
                        toolArgs.setLength(0);
                    }
                    return null;
                case "response.completed":
                    UnifiedUsage usage = null;
                    JsonNode u = root.path("response").path("usage");
                    if (!u.isMissingNode() && !u.isNull()) {
                        usage = UnifiedUsage.builder()
                                .promptTokens(u.path("input_tokens").asInt(0))
                                .completionTokens(u.path("output_tokens").asInt(0))
                                .totalTokens(u.path("total_tokens").asInt(0))
                                .cacheReadTokens(u.path("input_tokens_details").path("cached_tokens").asInt(0))
                                .cacheWriteTokens(0)
                                .build();
                    }
                    String status = root.path("response").path("status").asText("completed");
                    return UnifiedStreamChunk.builder()
                            .finishReason(mapStatus(status, false))
                            .usage(usage)
                            .build();
                default:
                    return null;
            }
        });
    }

    /**
     * IR chunks -> Responses 事件序列.
     * 生命周期: created -> output_item.added -> content_part.added ->
     *   output_text.delta(多次) -> output_text.done -> content_part.done -> output_item.done ->
     *   (function_call items 若有) -> response.completed.
     *
     * 状态ful: 首个文本 delta 前发 created/added/content_part.added, 末尾发 done 系列 + completed.
     * 工具调用 (tool_use) 当作独立 function_call item 在文本之后.
     */
    @Override
    public Flux<ServerSentEvent<String>> encodeClientStream(Flux<UnifiedStreamChunk> chunks) {
        String responseId = "resp_" + Long.toHexString(System.nanoTime());
        String itemId = "msg_" + Long.toHexString(System.nanoTime());
        AtomicInteger outputIndex = new AtomicInteger(0);
        AtomicReference<String> accumulatedText = new AtomicReference<>("");
        AtomicReference<Boolean> messageStarted = new AtomicReference<>(Boolean.FALSE);
        AtomicReference<Boolean> contentPartStarted = new AtomicReference<>(Boolean.FALSE);

        // 前置事件: created + output_item.added + content_part.added
        Flux<ServerSentEvent<String>> prefix = Flux.just(
                sse("response.created", eventResponseCreated(responseId)),
                sse("response.output_item.added", eventOutputItemAdded(responseId, itemId, "in_progress")),
                sse("response.content_part.added", eventContentPartAdded(responseId, itemId)));

        // 中间: 每个 delta 文本 chunk 发 output_text.delta
        Flux<ServerSentEvent<String>> deltas = chunks.flatMap(chunk -> {
            List<ServerSentEvent<String>> events = new ArrayList<>();
            if (chunk.getDeltaText() != null && !chunk.getDeltaText().isEmpty()) {
                if (!contentPartStarted.get()) {
                    // 文本开始前确保 content_part.added (prefix 已发, 但防御性)
                    contentPartStarted.set(Boolean.TRUE);
                    messageStarted.set(Boolean.TRUE);
                }
                accumulatedText.accumulateAndGet(chunk.getDeltaText(), (a, b) -> a + b);
                events.add(sse("response.output_text.delta",
                        eventTextDelta(responseId, itemId, chunk.getDeltaText())));
            }
            // 工具调用: 在文本之后, 关闭 message item 再发 function_call item
            if (chunk.getToolUseDelta() != null) {
                // 先关闭 message item (若已开)
                if (messageStarted.compareAndSet(Boolean.TRUE, Boolean.FALSE)) {
                    String fullText = accumulatedText.get();
                    events.add(sse("response.output_text.done", eventTextDone(responseId, itemId, fullText)));
                    events.add(sse("response.content_part.done", eventContentPartDone(responseId, itemId, fullText)));
                    events.add(sse("response.output_item.done",
                            eventOutputItemDone(responseId, itemId, "completed", fullText)));
                }
                // 发 function_call item
                UnifiedContent tu = chunk.getToolUseDelta();
                int idx = outputIndex.incrementAndGet();
                String fcId = "fc_" + Long.toHexString(System.nanoTime()) + idx;
                events.add(sse("response.output_item.added",
                        eventFunctionCallAdded(responseId, fcId, tu.getToolCallId(), tu.getToolName())));
                events.add(sse("response.function_call_arguments.done",
                        eventFunctionCallArgsDone(responseId, fcId, tu.getToolInput())));
                events.add(sse("response.output_item.done",
                        eventFunctionCallDone(responseId, fcId, tu.getToolCallId(), tu.getToolName(), tu.getToolInput())));
            }
            return Flux.fromIterable(events);
        });

        // 末尾: 若 message 仍开, 关闭它; 然后 response.completed
        Flux<ServerSentEvent<String>> suffix = Mono.fromSupplier(() -> {
            List<ServerSentEvent<String>> events = new ArrayList<>();
            if (messageStarted.get()) {
                String fullText = accumulatedText.get();
                events.add(sse("response.output_text.done", eventTextDone(responseId, itemId, fullText)));
                events.add(sse("response.content_part.done", eventContentPartDone(responseId, itemId, fullText)));
                events.add(sse("response.output_item.done",
                        eventOutputItemDone(responseId, itemId, "completed", fullText)));
            }
            events.add(sse("response.completed", eventResponseCompleted(responseId)));
            return events;
        }).<ServerSentEvent<String>>flatMapMany(Flux::fromIterable);

        return prefix.concatWith(deltas).concatWith(suffix);
    }

    // ===== Responses 流式事件构造 (W10.2) =====

    private ServerSentEvent<String> sse(String event, Map<String, Object> body) {
        return ServerSentEvent.<String>builder().event(event).data(writeJson(body)).build();
    }

    /** response.created: 初始 response 对象 (status: in_progress). */
    private Map<String, Object> eventResponseCreated(String responseId) {
        Map<String, Object> ev = baseEvent("response.created");
        ev.put("response", baseResponseObject(responseId, "in_progress", List.of(), null));
        return ev;
    }

    /** response.completed: 完整 response (含 output, usage). W10.2 简化: output 用空 (客户端从增量累计). */
    private Map<String, Object> eventResponseCompleted(String responseId) {
        Map<String, Object> ev = baseEvent("response.completed");
        ev.put("response", baseResponseObject(responseId, "completed", List.of(), null));
        return ev;
    }

    /** response.output_item.added (message item, status: in_progress). */
    private Map<String, Object> eventOutputItemAdded(String responseId, String itemId, String status) {
        Map<String, Object> ev = baseEvent("response.output_item.added");
        ev.put("output_index", 0);
        ev.put("item", messageItem(itemId, status, ""));
        return ev;
    }

    /** response.output_item.done (message item, status: completed, 含完整 text). */
    private Map<String, Object> eventOutputItemDone(String responseId, String itemId, String status, String text) {
        Map<String, Object> ev = baseEvent("response.output_item.done");
        ev.put("output_index", 0);
        ev.put("item", messageItem(itemId, status, text));
        return ev;
    }

    /** response.content_part.added. */
    private Map<String, Object> eventContentPartAdded(String responseId, String itemId) {
        Map<String, Object> ev = baseEvent("response.content_part.added");
        ev.put("item_id", itemId);
        ev.put("output_index", 0);
        ev.put("content_index", 0);
        ev.put("part", Map.of("type", "output_text", "text", "", "annotations", List.of()));
        return ev;
    }

    /** response.content_part.done. */
    private Map<String, Object> eventContentPartDone(String responseId, String itemId, String text) {
        Map<String, Object> ev = baseEvent("response.content_part.done");
        ev.put("item_id", itemId);
        ev.put("output_index", 0);
        ev.put("content_index", 0);
        ev.put("part", Map.of("type", "output_text", "text", text, "annotations", List.of()));
        return ev;
    }

    /** response.output_text.delta. */
    private Map<String, Object> eventTextDelta(String responseId, String itemId, String delta) {
        Map<String, Object> ev = baseEvent("response.output_text.delta");
        ev.put("item_id", itemId);
        ev.put("output_index", 0);
        ev.put("content_index", 0);
        ev.put("delta", delta);
        return ev;
    }

    /** response.output_text.done. */
    private Map<String, Object> eventTextDone(String responseId, String itemId, String text) {
        Map<String, Object> ev = baseEvent("response.output_text.done");
        ev.put("item_id", itemId);
        ev.put("output_index", 0);
        ev.put("content_index", 0);
        ev.put("text", text);
        return ev;
    }

    /** response.output_item.added (function_call item). */
    private Map<String, Object> eventFunctionCallAdded(String responseId, String fcId, String callId, String name) {
        Map<String, Object> ev = baseEvent("response.output_item.added");
        ev.put("output_index", 1);
        ev.put("item", functionCallItem(fcId, callId, name, "{}"));
        return ev;
    }

    /** response.function_call_arguments.done. */
    private Map<String, Object> eventFunctionCallArgsDone(String responseId, String fcId, Object input) {
        Map<String, Object> ev = baseEvent("response.function_call_arguments.done");
        ev.put("item_id", fcId);
        ev.put("output_index", 1);
        ev.put("arguments", toJsonString(input));
        return ev;
    }

    /** response.output_item.done (function_call item, 含完整 arguments). */
    private Map<String, Object> eventFunctionCallDone(String responseId, String fcId, String callId, String name, Object input) {
        Map<String, Object> ev = baseEvent("response.output_item.done");
        ev.put("output_index", 1);
        ev.put("item", functionCallItem(fcId, callId, name, toJsonString(input)));
        return ev;
    }

    private Map<String, Object> baseEvent(String type) {
        Map<String, Object> ev = new LinkedHashMap<>();
        ev.put("type", type);
        return ev;
    }

    private Map<String, Object> baseResponseObject(String responseId, String status, List<Object> output, UnifiedUsage usage) {
        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("id", responseId);
        resp.put("object", "response");
        resp.put("created_at", System.currentTimeMillis() / 1000);
        resp.put("status", status);
        resp.put("output", output);
        if (usage != null) {
            Map<String, Object> u = new LinkedHashMap<>();
            u.put("input_tokens", usage.getPromptTokens() == null ? 0 : usage.getPromptTokens());
            u.put("output_tokens", usage.getCompletionTokens() == null ? 0 : usage.getCompletionTokens());
            u.put("total_tokens", usage.getTotalTokens() == null ? 0 : usage.getTotalTokens());
            resp.put("usage", u);
        }
        return resp;
    }

    private Map<String, Object> messageItem(String itemId, String status, String text) {
        Map<String, Object> item = new LinkedHashMap<>();
        item.put("type", "message");
        item.put("id", itemId);
        item.put("role", "assistant");
        item.put("status", status);
        Map<String, Object> part = new LinkedHashMap<>();
        part.put("type", "output_text");
        part.put("text", text);
        part.put("annotations", List.of());
        item.put("content", List.of(part));
        return item;
    }

    private Map<String, Object> functionCallItem(String fcId, String callId, String name, String arguments) {
        Map<String, Object> item = new LinkedHashMap<>();
        item.put("type", "function_call");
        item.put("id", fcId);
        item.put("call_id", callId);
        item.put("name", name);
        item.put("arguments", arguments);
        item.put("status", "completed");
        return item;
    }

    // ===== 辅助方法 =====

    /** input message item (EasyInputMessage 或结构化 message) -> IR message. */
    private UnifiedMessage parseInputMessage(JsonNode item) {
        String role = item.path("role").asText("user");
        List<UnifiedContent> contents = new ArrayList<>();
        JsonNode content = item.path("content");
        if (content.isTextual()) {
            contents.add(UnifiedContent.builder().type("text").text(content.asText()).build());
        } else if (content.isArray()) {
            for (JsonNode part : content) {
                String ptype = part.path("type").asText();
                if ("input_text".equals(ptype) || "output_text".equals(ptype)) {
                    contents.add(UnifiedContent.builder().type("text").text(part.path("text").asText()).build());
                } else if ("input_image".equals(ptype)) {
                    contents.add(UnifiedContent.builder().type("image_url")
                            .imageUrl(part.path("image_url").asText()).build());
                }
            }
        }
        return UnifiedMessage.builder().role(role).contents(contents).build();
    }

    /** Responses tools[] (扁平) -> IR tools. name 在顶层 (不在 function.name). */
    private List<UnifiedTool> parseTools(JsonNode toolsNode) {
        if (toolsNode == null || !toolsNode.isArray()) {
            return null;
        }
        List<UnifiedTool> tools = new ArrayList<>();
        for (JsonNode t : toolsNode) {
            tools.add(UnifiedTool.builder()
                    .name(t.path("name").asText(null))
                    .description(t.path("description").asText(null))
                    .inputSchema(nodeToObject(t.path("parameters")))
                    .build());
        }
        return tools;
    }

    private UnifiedGenerationConfig parseConfig(JsonNode root) {
        JsonNode temp = root.get("temperature");
        JsonNode maxTokens = root.get("max_output_tokens"); // Responses 字段名 (非 max_tokens)
        JsonNode topP = root.get("top_p");
        if (temp == null && maxTokens == null && topP == null) {
            return null;
        }
        return UnifiedGenerationConfig.builder()
                .temperature(temp != null && !temp.isNull() ? temp.asDouble() : null)
                .maxTokens(maxTokens != null && !maxTokens.isNull() ? maxTokens.asInt() : null)
                .topP(topP != null && !topP.isNull() ? topP.asDouble() : null)
                .build();
    }

    /** status -> IR finishReason. 有 function_call->tool_calls, incomplete->length, failed->failed, 其余->stop. */
    private String mapStatus(String status, boolean hasFunctionCall) {
        if (hasFunctionCall) {
            return "tool_calls";
        }
        return switch (status) {
            case "incomplete" -> "length";
            case "failed" -> "failed";
            default -> "stop";
        };
    }

    /** IR finishReason -> Responses status. */
    private String mapFinishReasonToStatus(String finishReason) {
        if (finishReason == null) {
            return "completed";
        }
        return switch (finishReason) {
            case "length" -> "incomplete";
            case "failed", "error" -> "failed";
            default -> "completed";
        };
    }

    /** 抽 IR system messages 的 text (多个用 \n 拼). */
    private String extractSystem(List<UnifiedMessage> messages) {
        if (messages == null) {
            return null;
        }
        StringBuilder sb = new StringBuilder();
        for (UnifiedMessage m : messages) {
            if ("system".equals(m.getRole()) && m.getContents() != null) {
                for (UnifiedContent c : m.getContents()) {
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

    /** IR text contents -> string (EasyInputMessage content). */
    private String toContentString(List<UnifiedContent> contents) {
        StringBuilder sb = new StringBuilder();
        for (UnifiedContent c : contents) {
            if ("text".equals(c.getType()) && c.getText() != null) {
                sb.append(c.getText());
            }
        }
        return sb.toString();
    }

    /** tool_result 转字符串 (Responses function_call_output.output). */
    private String resultAsString(UnifiedContent c) {
        if (c.getToolInput() == null) {
            return "";
        }
        if (c.getToolInput() instanceof String s) {
            return s;
        }
        return toJsonString(c.getToolInput());
    }

    /** 从 IR message contents 抽 text. */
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

    /** 解析 arguments/output (JSON 字符串) -> 对象. 二次解析 (同 OpenAIChatCodec). */
    private Object parseJsonArg(JsonNode node) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return null;
        }
        if (node.isTextual()) {
            try {
                return nodeToObject(objectMapper.readTree(node.asText()));
            } catch (Exception e) {
                return node.asText();
            }
        }
        return nodeToObject(node);
    }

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

    private String toJsonString(Object obj) {
        if (obj == null) {
            return "{}";
        }
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (Exception e) {
            return "{}";
        }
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
