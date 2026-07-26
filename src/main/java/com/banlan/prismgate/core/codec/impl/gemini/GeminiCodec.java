package com.banlan.prismgate.core.codec.impl.gemini;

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

/**
 * Gemini v1beta generateContent 编解码.
 * W5 实现 G<->O 双向 (decode/encode/decodeUpstream/encodeClient 四个全实现).
 *
 * 关键差异 (DESIGN.md 6.2):
 *   - path: /v1beta/models/{model}:generateContent (model 在 path 不在 body). URL 拼接在 ChatService 处理.
 *   - 消息: contents[].parts[].text (不是 messages/content). systemInstruction 顶层.
 *   - role: user/model (model = assistant!). IR 用 assistant, 转换时映射.
 *   - config: generationConfig{temperature,maxOutputTokens,topP,stopSequences} (嵌套对象).
 *   - finishReason: STOP/MAX_TOKENS/SAFETY (大写枚举). IR 用小写 stop/length/safety.
 *   - usage: usageMetadata{promptTokenCount,candidatesTokenCount,totalTokenCount}.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class GeminiCodec implements RequestCodec, ResponseCodec, StreamCodec {

    public static final String PROTOCOL = "GEMINI";

    private final ObjectMapper objectMapper;

    @Override
    public String protocol() {
        return PROTOCOL;
    }

    /** 入口: Gemini body -> IR. model 不在 body (在 path), 由 ChatService 塞入 IR.model. */
    @Override
    public UnifiedChatRequest decode(String rawBody) {
        return decode(readTree(rawBody));
    }

    @Override
    public UnifiedChatRequest decode(JsonNode root) {
        List<UnifiedMessage> messages = new ArrayList<>();

        // systemInstruction -> messages[role=system]
        JsonNode sysInst = root.path("systemInstruction");
        if (!sysInst.isMissingNode() && !sysInst.isNull()) {
            String sysText = extractPartsText(sysInst.path("parts"));
            if (sysText != null && !sysText.isEmpty()) {
                messages.add(UnifiedMessage.builder().role("system")
                        .contents(List.of(UnifiedContent.builder().type("text").text(sysText).build())).build());
            }
        }

        // contents -> messages (role: user/model -> user/assistant), parts 含 text/functionCall/functionResponse
        for (JsonNode c : root.path("contents")) {
            String role = mapRoleFromGemini(c.path("role").asText("user"));
            List<UnifiedContent> contents = parseGeminiParts(c.path("parts"));
            messages.add(UnifiedMessage.builder().role(role).contents(contents).build());
        }

        UnifiedGenerationConfig config = parseGenerationConfig(root.path("generationConfig"));
        boolean stream = false; // Gemini 流式用 :streamGenerateContent 端点, W6.5
        List<UnifiedTool> tools = parseGeminiTools(root.path("tools"));
        String toolChoice = root.path("tool_choice").isTextual() ? root.path("tool_choice").asText() : null;
        return UnifiedChatRequest.builder()
                .messages(messages)
                .config(config)
                .stream(stream)
                .tools(tools)
                .toolChoice(toolChoice)
                .build();
    }

    /** Gemini parts[] -> IR contents. text / functionCall / functionResponse / inlineData / fileData. */
    private List<UnifiedContent> parseGeminiParts(JsonNode parts) {
        List<UnifiedContent> contents = new ArrayList<>();
        if (parts == null || !parts.isArray()) {
            return contents;
        }
        for (JsonNode p : parts) {
            String text = p.path("text").asText("");
            if (!text.isEmpty()) {
                contents.add(UnifiedContent.builder().type("text").text(text).build());
            }
            JsonNode fc = p.path("functionCall");
            if (!fc.isMissingNode() && !fc.isNull()) {
                // Gemini functionCall: name + args(对象). id 用 name 派生 (Gemini 无 id)
                String name = fc.path("name").asText(null);
                contents.add(UnifiedContent.builder().type("tool_use")
                        .toolCallId(name).toolName(name).toolInput(nodeToObject(fc.path("args")))
                        .build());
            }
            JsonNode fr = p.path("functionResponse");
            if (!fr.isMissingNode() && !fr.isNull()) {
                // Gemini functionResponse: name + response(对象). 用 name 关联 (Gemini 无 tool_use_id)
                String name = fr.path("name").asText(null);
                contents.add(UnifiedContent.builder().type("tool_result")
                        .toolCallId(name).toolInput(nodeToObject(fr.path("response")))
                        .build());
            }
            JsonNode inline = p.path("inlineData");
            if (!inline.isMissingNode() && !inline.isNull()) {
                String mime = inline.path("mimeType").asText("image/png");
                String data = inline.path("data").asText("");
                if (!data.isEmpty()) {
                    contents.add(UnifiedContent.builder().type("image_url")
                            .imageUrl("data:" + mime + ";base64," + data).build());
                }
            }
            JsonNode fileData = p.path("fileData");
            if (!fileData.isMissingNode() && !fileData.isNull()) {
                String uri = fileData.path("fileUri").asText(null);
                if (uri != null && !uri.isBlank()) {
                    contents.add(UnifiedContent.builder().type("image_url").imageUrl(uri).build());
                }
            }
        }
        return contents;
    }

    /** Gemini tools[] -> IR tools. function_declarations -> UnifiedTool. */
    private List<UnifiedTool> parseGeminiTools(JsonNode toolsNode) {
        if (toolsNode == null || !toolsNode.isArray()) {
            return null;
        }
        List<UnifiedTool> tools = new ArrayList<>();
        for (JsonNode t : toolsNode) {
            JsonNode fds = t.path("function_declarations");
            if (fds.isArray()) {
                for (JsonNode fd : fds) {
                    tools.add(UnifiedTool.builder()
                            .name(fd.path("name").asText(null))
                            .description(fd.path("description").asText(null))
                            .inputSchema(nodeToObject(fd.path("parameters")))
                            .build());
                }
            }
        }
        return tools;
    }

    /** 出口: IR -> Gemini body. body 不含 model (在 path). role assistant -> model. */
    @Override
    public String encode(UnifiedChatRequest req) {
        Map<String, Object> body = new LinkedHashMap<>();

        // system 抽到 systemInstruction
        String system = extractSystem(req.getMessages());
        if (system != null && !system.isEmpty()) {
            body.put("systemInstruction", Map.of("parts", List.of(Map.of("text", system))));
        }

        // messages -> contents (跳过 system)
        List<Map<String, Object>> contents = new ArrayList<>();
        if (req.getMessages() != null) {
            for (UnifiedMessage m : req.getMessages()) {
                if ("system".equals(m.getRole())) {
                    continue;
                }
                Map<String, Object> c = new LinkedHashMap<>();
                c.put("role", mapRoleToGemini(m.getRole()));
                c.put("parts", toGeminiParts(m.getContents()));
                contents.add(c);
            }
        }
        body.put("contents", contents);

        // config -> generationConfig
        if (req.getConfig() != null) {
            Map<String, Object> genConfig = new LinkedHashMap<>();
            if (req.getConfig().getTemperature() != null) {
                genConfig.put("temperature", req.getConfig().getTemperature());
            }
            if (req.getConfig().getMaxTokens() != null) {
                genConfig.put("maxOutputTokens", req.getConfig().getMaxTokens());
            }
            if (req.getConfig().getTopP() != null) {
                genConfig.put("topP", req.getConfig().getTopP());
            }
            if (req.getConfig().getStop() != null && !req.getConfig().getStop().isEmpty()) {
                genConfig.put("stopSequences", req.getConfig().getStop());
            }
            if (!genConfig.isEmpty()) {
                body.put("generationConfig", genConfig);
            }
        }
        // W6: tools -> function_declarations（缺 name 丢弃；缺 parameters 补空 object）
        if (req.getTools() != null && !req.getTools().isEmpty()) {
            List<Map<String, Object>> fds = new ArrayList<>();
            for (UnifiedTool t : req.getTools()) {
                if (t.getName() == null || t.getName().isBlank()) {
                    continue;
                }
                Map<String, Object> fd = new LinkedHashMap<>();
                fd.put("name", t.getName());
                if (t.getDescription() != null) {
                    fd.put("description", t.getDescription());
                }
                fd.put("parameters", t.getInputSchema() != null
                        ? t.getInputSchema() : Map.of("type", "object", "properties", Map.of()));
                fds.add(fd);
            }
            if (!fds.isEmpty()) {
                body.put("tools", List.of(Map.of("function_declarations", fds)));
            }
        }
        // 官方 toolConfig.functionCallingConfig.mode：AUTO / NONE / ANY
        Object toolConfig = toGeminiToolConfig(req.getToolChoice());
        if (toolConfig != null) {
            body.put("toolConfig", toolConfig);
        }
        return writeJson(body);
    }

    /** 出口响应: Gemini 响应 -> IR. candidates[0].content.parts -> text, finishReason 大写->小写. */
    @Override
    public UnifiedChatResponse decodeUpstream(String raw) {
        JsonNode root = readTree(raw);
        JsonNode candidate = root.path("candidates").path(0);
        JsonNode parts = candidate.path("content").path("parts");

        List<UnifiedContent> contents = parseGeminiParts(parts);
        UnifiedMessage message = UnifiedMessage.builder().role("assistant").contents(contents).build();
        boolean hasFunctionCall = false;
        for (UnifiedContent c : contents) {
            if ("tool_use".equals(c.getType())) {
                hasFunctionCall = true;
                break;
            }
        }
        String finishReason = hasFunctionCall
                ? "tool_calls"
                : mapFinishReasonFromGemini(candidate.path("finishReason").asText(null));

        UnifiedUsage usage = null;
        JsonNode u = root.path("usageMetadata");
        if (!u.isMissingNode() && !u.isNull()) {
            usage = UnifiedUsage.builder()
                    .promptTokens(u.path("promptTokenCount").asInt(0))
                    .completionTokens(u.path("candidatesTokenCount").asInt(0))
                    .totalTokens(u.path("totalTokenCount").asInt(0))
                    .cacheReadTokens(u.path("cachedContentTokenCount").asInt(0))
                    .cacheWriteTokens(0)
                    .build();
        }
        return UnifiedChatResponse.builder()
                .message(message)
                .finishReason(finishReason)
                .usage(usage)
                .build();
    }

    /** 入口响应: IR -> Gemini 响应. role assistant -> model, finishReason 小写->大写. */
    @Override
    public Object encodeClient(UnifiedChatResponse resp) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("candidates", List.of(Map.of(
                "content", Map.of(
                        "role", "model",
                        "parts", toGeminiParts(resp.getMessage() == null ? null : resp.getMessage().getContents())),
                "finishReason", mapFinishReasonToGemini(resp.getFinishReason()),
                "index", 0)));
        if (resp.getUsage() != null) {
            UnifiedUsage u = resp.getUsage();
            Map<String, Object> usage = new LinkedHashMap<>();
            usage.put("promptTokenCount", u.getPromptTokens() == null ? 0 : u.getPromptTokens());
            usage.put("candidatesTokenCount", u.getCompletionTokens() == null ? 0 : u.getCompletionTokens());
            usage.put("totalTokenCount", u.getTotalTokens() == null ? 0 : u.getTotalTokens());
            usage.put("cachedContentTokenCount", u.getCacheReadTokens() == null ? 0 : u.getCacheReadTokens());
            body.put("usageMetadata", usage);
        }
        return body;
    }

    /** parts[] 提取文本拼接. */
    private String extractPartsText(JsonNode parts) {
        if (parts == null || parts.isMissingNode() || parts.isNull()) {
            return null;
        }
        StringBuilder sb = new StringBuilder();
        for (JsonNode p : parts) {
            String t = p.path("text").asText("");
            if (!t.isEmpty()) {
                sb.append(t);
            }
        }
        return sb.toString();
    }

    // ===== StreamCodec =====

    /**
     * 上游 SSE chunk → IR chunk.
     * 支持 text 增量、functionCall → tool_use、finishReason；有 FC 时 finish 标 tool_calls。
     */
    @Override
    public Flux<UnifiedStreamChunk> decodeUpstreamStream(Flux<ServerSentEvent<String>> upstream) {
        return upstream.concatMap(sse -> {
            String data = sse.data();
            if (data == null) {
                return Flux.empty();
            }
            JsonNode root = readTree(data);
            JsonNode candidate = root.path("candidates").path(0);
            JsonNode parts = candidate.path("content").path("parts");
            // 思考模型的 parts[].thought=true 是推理内容，必须先摘出去，否则会混进正文
            StringBuilder thinking = new StringBuilder();
            com.fasterxml.jackson.databind.node.ArrayNode plainParts = objectMapper.createArrayNode();
            if (parts.isArray()) {
                for (JsonNode p : parts) {
                    if (p.path("thought").asBoolean(false)) {
                        thinking.append(p.path("text").asText(""));
                    } else {
                        plainParts.add(p);
                    }
                }
            }
            List<UnifiedContent> parsed = parseGeminiParts(plainParts);
            String text = null;
            List<UnifiedStreamChunk> out = new ArrayList<>();
            boolean hasTool = false;
            for (UnifiedContent c : parsed) {
                if ("text".equals(c.getType()) && c.getText() != null && !c.getText().isEmpty()) {
                    if (text == null) {
                        text = c.getText();
                    } else {
                        text = text + c.getText();
                    }
                } else if ("tool_use".equals(c.getType())) {
                    hasTool = true;
                    out.add(UnifiedStreamChunk.builder().toolUseDelta(c).build());
                }
            }
            if (text != null && !text.isEmpty()) {
                out.add(0, UnifiedStreamChunk.builder().deltaText(text).build());
            }
            // 推理排在正文之前，与模型实际产出顺序一致
            if (thinking.length() > 0) {
                out.add(0, UnifiedStreamChunk.builder().deltaReasoning(thinking.toString()).build());
            }
            String rawFinish = candidate.path("finishReason").asText(null);
            String finishReason = rawFinish == null ? null
                    : (hasTool ? "tool_calls" : mapFinishReasonFromGemini(rawFinish));
            // 仅有 FC 无显式 finish 时，仍在本 chunk 结束时标 tool_calls（官方常带 STOP）
            if (finishReason == null && hasTool && out.stream().anyMatch(c -> c.getToolUseDelta() != null)
                    && candidate.has("finishReason") && !candidate.path("finishReason").isNull()) {
                finishReason = "tool_calls";
            }
            JsonNode u = root.path("usageMetadata");
            UnifiedUsage usage = u.isMissingNode() || u.isNull() ? null : UnifiedUsage.builder()
                    .promptTokens(u.path("promptTokenCount").asInt(0))
                    .completionTokens(u.path("candidatesTokenCount").asInt(0))
                    .totalTokens(u.path("totalTokenCount").asInt(0))
                    .cacheReadTokens(u.path("cachedContentTokenCount").asInt(0))
                    .cacheWriteTokens(0)
                    .build();
            if (finishReason != null || usage != null) {
                out.add(UnifiedStreamChunk.builder().finishReason(finishReason).usage(usage).build());
            }
            if (out.isEmpty()) {
                return Flux.empty();
            }
            return Flux.fromIterable(out);
        });
    }

    /** IR chunk → 客户端 SSE. 支持 text / tool_use；无 [DONE]. */
    @Override
    public Flux<ServerSentEvent<String>> encodeClientStream(Flux<UnifiedStreamChunk> chunks) {
        return chunks.map(c -> {
                    Map<String, Object> body = new LinkedHashMap<>();
                    Map<String, Object> candidate = new LinkedHashMap<>();
                    candidate.put("index", 0);
                    Map<String, Object> content = new LinkedHashMap<>();
                    content.put("role", "model");
                    List<Map<String, Object>> parts = new ArrayList<>();
                    // 推理内容用官方 thought 标记，客户端可据此与正文区分
                    if (c.getDeltaReasoning() != null) {
                        parts.add(Map.of("text", c.getDeltaReasoning(), "thought", true));
                    }
                    if (c.getDeltaText() != null) {
                        parts.add(Map.of("text", c.getDeltaText()));
                    }
                    if (c.getToolUseDelta() != null) {
                        UnifiedContent tu = c.getToolUseDelta();
                        Map<String, Object> fc = new LinkedHashMap<>();
                        fc.put("name", tu.getToolName());
                        fc.put("args", tu.getToolInput() == null ? Map.of() : tu.getToolInput());
                        parts.add(Map.of("functionCall", fc));
                    }
                    content.put("parts", parts);
                    candidate.put("content", content);
                    if (c.getFinishReason() != null) {
                        candidate.put("finishReason", mapFinishReasonToGemini(c.getFinishReason()));
                    }
                    body.put("candidates", List.of(candidate));
                    return ServerSentEvent.<String>builder().data(writeJson(body)).build();
                });
    }

    /** Gemini role -> IR role: model -> assistant, 其余直传. */
    private String mapRoleFromGemini(String role) {
        return "model".equals(role) ? "assistant" : role;
    }

    /** IR role -> Gemini role: assistant -> model, 其余直传. */
    private String mapRoleToGemini(String role) {
        return "assistant".equals(role) ? "model" : role;
    }

    private UnifiedGenerationConfig parseGenerationConfig(JsonNode gc) {
        if (gc.isMissingNode() || gc.isNull()) {
            return null;
        }
        JsonNode temp = gc.get("temperature");
        JsonNode maxTokens = gc.get("maxOutputTokens");
        JsonNode topP = gc.get("topP");
        JsonNode stop = gc.get("stopSequences");
        if (temp == null && maxTokens == null && topP == null && stop == null) {
            return null;
        }
        List<String> stopList = null;
        if (stop != null && !stop.isNull() && stop.isArray()) {
            stopList = new ArrayList<>();
            for (JsonNode s : stop) {
                stopList.add(s.asText());
            }
        }
        return UnifiedGenerationConfig.builder()
                .temperature(temp != null && !temp.isNull() ? temp.asDouble() : null)
                .maxTokens(maxTokens != null && !maxTokens.isNull() ? maxTokens.asInt() : null)
                .topP(topP != null && !topP.isNull() ? topP.asDouble() : null)
                .stop(stopList)
                .build();
    }

    /** 从 IR messages 抽 system (同 Anthropic). */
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

    private List<Map<String, Object>> toGeminiParts(List<UnifiedContent> contents) {
        List<Map<String, Object>> parts = new ArrayList<>();
        if (contents == null) {
            return parts;
        }
        for (UnifiedContent c : contents) {
            if ("text".equals(c.getType())) {
                parts.add(Map.of("text", c.getText() == null ? "" : c.getText()));
            } else if ("tool_use".equals(c.getType())) {
                // W6: tool_use -> functionCall{name, args(对象)}. Gemini 用 name 关联, 无 id.
                Map<String, Object> fc = new LinkedHashMap<>();
                fc.put("name", c.getToolName());
                fc.put("args", c.getToolInput() == null ? Map.of() : c.getToolInput());
                parts.add(Map.of("functionCall", fc));
            } else if ("tool_result".equals(c.getType())) {
                // W6: tool_result -> functionResponse{name, response(对象)}
                Map<String, Object> fr = new LinkedHashMap<>();
                fr.put("name", c.getToolName() == null ? c.getToolCallId() : c.getToolName());
                fr.put("response", c.getToolInput() == null ? Map.of() : c.getToolInput());
                parts.add(Map.of("functionResponse", fr));
            } else if ("image_url".equals(c.getType()) && c.getImageUrl() != null && !c.getImageUrl().isBlank()) {
                Map<String, Object> imagePart = toGeminiImagePart(c.getImageUrl());
                if (imagePart != null) {
                    parts.add(imagePart);
                }
            }
        }
        return parts;
    }

    /** data URI → inlineData；http(s) URL → fileData.fileUri. */
    private Map<String, Object> toGeminiImagePart(String imageUrl) {
        if (imageUrl.startsWith("data:") && imageUrl.contains(";base64,")) {
            int comma = imageUrl.indexOf(',');
            String meta = imageUrl.substring(5, comma);
            String data = imageUrl.substring(comma + 1);
            String mimeType = meta.contains(";") ? meta.substring(0, meta.indexOf(';')) : meta;
            if (mimeType.isBlank()) {
                mimeType = "image/png";
            }
            Map<String, Object> inline = new LinkedHashMap<>();
            inline.put("mimeType", mimeType);
            inline.put("data", data);
            return Map.of("inlineData", inline);
        }
        Map<String, Object> fileData = new LinkedHashMap<>();
        fileData.put("fileUri", imageUrl);
        return Map.of("fileData", fileData);
    }

    /** IR toolChoice → toolConfig.functionCallingConfig（含具名 allowedFunctionNames）. */
    private Object toGeminiToolConfig(String toolChoice) {
        if (toolChoice == null || toolChoice.isBlank()) {
            return null;
        }
        String v = toolChoice.trim();
        String lower = v.toLowerCase();
        Map<String, Object> fcc = new LinkedHashMap<>();
        switch (lower) {
            case "none" -> fcc.put("mode", "NONE");
            case "auto" -> fcc.put("mode", "AUTO");
            case "required", "any" -> fcc.put("mode", "ANY");
            default -> {
                // 具名工具：ANY + allowedFunctionNames
                fcc.put("mode", "ANY");
                fcc.put("allowedFunctionNames", List.of(v));
            }
        }
        return Map.of("functionCallingConfig", fcc);
    }

    /** Gemini finishReason (大写) -> IR (小写). */
    private String mapFinishReasonFromGemini(String fr) {
        if (fr == null) {
            return null;
        }
        return switch (fr) {
            case "STOP" -> "stop";
            case "MAX_TOKENS" -> "length";
            case "SAFETY" -> "safety";
            case "RECITATION" -> "safety";
            default -> "stop";
        };
    }

    /** IR finishReason (小写) -> Gemini (大写). */
    private String mapFinishReasonToGemini(String fr) {
        if (fr == null) {
            return "STOP";
        }
        return switch (fr) {
            case "stop" -> "STOP";
            case "length" -> "MAX_TOKENS";
            case "safety" -> "SAFETY";
            case "tool_calls" -> "STOP";
            default -> "STOP";
        };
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
