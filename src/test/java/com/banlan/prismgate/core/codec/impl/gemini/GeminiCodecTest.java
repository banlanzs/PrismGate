package com.banlan.prismgate.core.codec.impl.gemini;

import com.banlan.prismgate.core.ir.UnifiedChatRequest;
import com.banlan.prismgate.core.ir.UnifiedChatResponse;
import com.banlan.prismgate.core.ir.UnifiedContent;
import com.banlan.prismgate.core.ir.UnifiedGenerationConfig;
import com.banlan.prismgate.core.ir.UnifiedMessage;
import com.banlan.prismgate.core.ir.UnifiedUsage;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class GeminiCodecTest {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final GeminiCodec codec = new GeminiCodec(objectMapper);

    @Test
    void decode_systemInstructionAndContents() {
        String body = "{\"systemInstruction\":{\"parts\":[{\"text\":\"be terse\"}]},"
                + "\"contents\":[{\"role\":\"user\",\"parts\":[{\"text\":\"hi\"}]}],"
                + "\"generationConfig\":{\"temperature\":0.5,\"maxOutputTokens\":100}}";
        UnifiedChatRequest ir = codec.decode(body);

        // systemInstruction -> messages[role=system]
        assertThat(ir.getMessages()).hasSize(2);
        assertThat(ir.getMessages().get(0).getRole()).isEqualTo("system");
        assertThat(ir.getMessages().get(0).getContents().get(0).getText()).isEqualTo("be terse");
        // contents -> messages
        assertThat(ir.getMessages().get(1).getRole()).isEqualTo("user");
        assertThat(ir.getMessages().get(1).getContents().get(0).getText()).isEqualTo("hi");
        // generationConfig -> config
        assertThat(ir.getConfig().getTemperature()).isEqualTo(0.5);
        assertThat(ir.getConfig().getMaxTokens()).isEqualTo(100);
    }

    @Test
    void decode_roleModelToAssistant() {
        String body = "{\"contents\":[{\"role\":\"model\",\"parts\":[{\"text\":\"hello\"}]},"
                + "{\"role\":\"user\",\"parts\":[{\"text\":\"next\"}]}]}";
        UnifiedChatRequest ir = codec.decode(body);
        // Gemini "model" role -> IR "assistant"
        assertThat(ir.getMessages().get(0).getRole()).isEqualTo("assistant");
        assertThat(ir.getMessages().get(1).getRole()).isEqualTo("user");
    }

    @Test
    void encode_systemToSystemInstruction_bodyNoModel() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("ignored")
                .messages(List.of(
                        UnifiedMessage.builder().role("system")
                                .contents(List.of(UnifiedContent.builder().type("text").text("be terse").build())).build(),
                        UnifiedMessage.builder().role("user")
                                .contents(List.of(UnifiedContent.builder().type("text").text("hi").build())).build(),
                        UnifiedMessage.builder().role("assistant")
                                .contents(List.of(UnifiedContent.builder().type("text").text("hello").build())).build()))
                .config(UnifiedGenerationConfig.builder().maxTokens(100).temperature(0.5).stop(List.of("END")).build())
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));

        // body 不含 model (Gemini model 在 path)
        assertThat(body.has("model")).isFalse();
        // system -> systemInstruction
        assertThat(body.get("systemInstruction").get("parts").get(0).get("text").asText()).isEqualTo("be terse");
        // assistant role -> model
        assertThat(body.get("contents").size()).isEqualTo(2); // 跳过 system
        assertThat(body.get("contents").get(0).get("role").asText()).isEqualTo("user");
        assertThat(body.get("contents").get(1).get("role").asText()).isEqualTo("model");
        // config -> generationConfig
        assertThat(body.get("generationConfig").get("maxOutputTokens").asInt()).isEqualTo(100);
        assertThat(body.get("generationConfig").get("temperature").asDouble()).isEqualTo(0.5);
        assertThat(body.get("generationConfig").get("stopSequences").get(0).asText()).isEqualTo("END");
    }

    @Test
    void decodeUpstream_mapsCandidatesAndUsage() {
        String upstream = "{\"candidates\":[{\"index\":0,\"content\":{\"role\":\"model\","
                + "\"parts\":[{\"text\":\"hello\"}]},\"finishReason\":\"STOP\"}],"
                + "\"usageMetadata\":{\"promptTokenCount\":10,\"candidatesTokenCount\":20,\"totalTokenCount\":30}}";
        UnifiedChatResponse ir = codec.decodeUpstream(upstream);

        assertThat(ir.getMessage().getContents().get(0).getText()).isEqualTo("hello");
        assertThat(ir.getFinishReason()).isEqualTo("stop"); // STOP -> stop
        assertThat(ir.getUsage().getPromptTokens()).isEqualTo(10);
        assertThat(ir.getUsage().getCompletionTokens()).isEqualTo(20);
        assertThat(ir.getUsage().getTotalTokens()).isEqualTo(30);
    }

    @Test
    void decodeUpstream_maxTokensAndSafety() {
        String upstream = "{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"x\"}]},"
                + "\"finishReason\":\"MAX_TOKENS\"}]}";
        assertThat(codec.decodeUpstream(upstream).getFinishReason()).isEqualTo("length");
        String upstream2 = "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"x\"}]},\"finishReason\":\"SAFETY\"}]}";
        assertThat(codec.decodeUpstream(upstream2).getFinishReason()).isEqualTo("safety");
    }

    @Test
    void decodeUpstream_mapsCachedContentTokens() {
        String upstream = """
                {"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}],
                 "usageMetadata":{"promptTokenCount":258736,"candidatesTokenCount":3568,
                 "totalTokenCount":262304,"cachedContentTokenCount":253167}}
                """;
        UnifiedUsage usage = codec.decodeUpstream(upstream).getUsage();

        assertThat(usage.getCacheReadTokens()).isEqualTo(253167);
        assertThat(usage.getCacheWriteTokens()).isZero();
    }

    @Test
    void encodeClient_buildsGeminiResponse() throws Exception {
        UnifiedChatResponse resp = UnifiedChatResponse.builder()
                .message(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hello").build())).build())
                .finishReason("stop")
                .usage(UnifiedUsage.builder()
                        .promptTokens(10).completionTokens(20).totalTokens(30).build())
                .build();
        JsonNode node = objectMapper.valueToTree(codec.encodeClient(resp));

        // role assistant -> model
        assertThat(node.get("candidates").get(0).get("content").get("role").asText()).isEqualTo("model");
        assertThat(node.get("candidates").get(0).get("content").get("parts").get(0).get("text").asText()).isEqualTo("hello");
        // stop -> STOP
        assertThat(node.get("candidates").get(0).get("finishReason").asText()).isEqualTo("STOP");
        assertThat(node.get("usageMetadata").get("promptTokenCount").asInt()).isEqualTo(10);
        assertThat(node.get("usageMetadata").get("candidatesTokenCount").asInt()).isEqualTo(20);
        assertThat(node.get("usageMetadata").get("totalTokenCount").asInt()).isEqualTo(30);
    }

    @Test
    void encodeClient_lengthMapsToMaxTokens() {
        UnifiedChatResponse resp = UnifiedChatResponse.builder()
                .message(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("text").text("x").build())).build())
                .finishReason("length").build();
        JsonNode node = objectMapper.valueToTree(codec.encodeClient(resp));
        assertThat(node.get("candidates").get(0).get("finishReason").asText()).isEqualTo("MAX_TOKENS");
    }

    @Test
    void decode_functionCallToToolUse() {
        // Gemini functionCall: name + args(对象), 无 id (用 name 关联)
        String body = "{\"contents\":[{\"role\":\"model\",\"parts\":[{\"functionCall\":"
                + "{\"name\":\"weather\",\"args\":{\"city\":\"BJ\"}}}]}],"
                + "\"tools\":[{\"function_declarations\":[{\"name\":\"weather\","
                + "\"description\":\"get weather\",\"parameters\":{\"type\":\"object\"}}]}]}";
        UnifiedChatRequest ir = codec.decode(body);
        assertThat(ir.getTools()).hasSize(1);
        assertThat(ir.getTools().get(0).getName()).isEqualTo("weather");
        UnifiedContent tu = ir.getMessages().get(0).getContents().get(0);
        assertThat(tu.getType()).isEqualTo("tool_use");
        assertThat(tu.getToolName()).isEqualTo("weather");
        // Gemini 无 id, 用 name 派生
        assertThat(tu.getToolCallId()).isEqualTo("weather");
        assertThat(((java.util.Map<?, ?>) tu.getToolInput()).get("city")).isEqualTo("BJ");
    }

    @Test
    void decode_functionResponseToToolResult() {
        String body = "{\"contents\":[{\"role\":\"user\",\"parts\":[{\"functionResponse\":"
                + "{\"name\":\"weather\",\"response\":{\"temp\":25}}}]}]}";
        UnifiedChatRequest ir = codec.decode(body);
        UnifiedContent tr = ir.getMessages().get(0).getContents().get(0);
        assertThat(tr.getType()).isEqualTo("tool_result");
        assertThat(tr.getToolCallId()).isEqualTo("weather");
        assertThat(((java.util.Map<?, ?>) tr.getToolInput()).get("temp")).isEqualTo(25);
    }

    @Test
    void encode_toolUseToFunctionCall() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("ignored")
                .messages(List.of(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("tool_use")
                                .toolName("weather").toolCallId("weather")
                                .toolInput(java.util.Map.of("city", "BJ")).build())).build()))
                .tools(List.of(com.banlan.prismgate.core.ir.UnifiedTool.builder()
                        .name("weather").inputSchema(java.util.Map.of("type", "object")).build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        // tools -> function_declarations
        assertThat(body.get("tools").get(0).get("function_declarations").get(0).get("name").asText()).isEqualTo("weather");
        // tool_use -> functionCall
        JsonNode fc = body.get("contents").get(0).get("parts").get(0).get("functionCall");
        assertThat(fc.get("name").asText()).isEqualTo("weather");
        // args 是对象 (非字符串)
        assertThat(fc.get("args").isObject()).isTrue();
        assertThat(fc.get("args").get("city").asText()).isEqualTo("BJ");
    }

    @Test
    void decodeUpstream_functionCall() {
        String upstream = "{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":["
                + "{\"functionCall\":{\"name\":\"weather\",\"args\":{\"city\":\"BJ\"}}}]},"
                + "\"finishReason\":\"STOP\"}]}";
        UnifiedChatResponse ir = codec.decodeUpstream(upstream);
        UnifiedContent tu = ir.getMessage().getContents().get(0);
        assertThat(tu.getType()).isEqualTo("tool_use");
        assertThat(tu.getToolName()).isEqualTo("weather");
        assertThat(((java.util.Map<?, ?>) tu.getToolInput()).get("city")).isEqualTo("BJ");
    }

    @Test
    void encodeClient_toolUseToFunctionCall() throws Exception {
        UnifiedChatResponse resp = UnifiedChatResponse.builder()
                .message(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("tool_use")
                                .toolName("weather").toolCallId("weather")
                                .toolInput(java.util.Map.of("city", "BJ")).build())).build())
                .finishReason("tool_calls").build();
        JsonNode node = objectMapper.valueToTree(codec.encodeClient(resp));
        JsonNode fc = node.get("candidates").get(0).get("content").get("parts").get(0).get("functionCall");
        assertThat(fc.get("name").asText()).isEqualTo("weather");
        assertThat(fc.get("args").get("city").asText()).isEqualTo("BJ");
    }

    @Test
    void decodeUpstream_functionCall_finishReasonIsToolCalls() {
        // 官方无独立 tool finishReason；有 functionCall 时应标 IR tool_calls
        String upstream = "{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":["
                + "{\"functionCall\":{\"name\":\"weather\",\"args\":{\"city\":\"BJ\"}}}]},"
                + "\"finishReason\":\"STOP\"}]}";
        assertThat(codec.decodeUpstream(upstream).getFinishReason()).isEqualTo("tool_calls");
    }

    @Test
    void encode_imageUrl_toInlineDataOrFileUri() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(
                                UnifiedContent.builder().type("text").text("see").build(),
                                UnifiedContent.builder().type("image_url")
                                        .imageUrl("https://example.com/a.png").build()))
                        .build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        JsonNode parts = body.get("contents").get(0).get("parts");
        assertThat(parts.get(0).get("text").asText()).isEqualTo("see");
        // 远程 URL：fileData.fileUri（官方支持 fileData）
        assertThat(parts.get(1).get("fileData").get("fileUri").asText()).isEqualTo("https://example.com/a.png");
    }

    @Test
    void encode_imageUrl_dataUri_toInlineData() throws Exception {
        String dataUri = "data:image/jpeg;base64,/9j/4AAQ=";
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("image_url")
                                .imageUrl(dataUri).build())).build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        JsonNode inline = body.get("contents").get(0).get("parts").get(0).get("inlineData");
        assertThat(inline.get("mimeType").asText()).isEqualTo("image/jpeg");
        assertThat(inline.get("data").asText()).isEqualTo("/9j/4AAQ=");
    }

    @Test
    void encode_toolChoice_writesToolConfig() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hi").build())).build()))
                .tools(List.of(com.banlan.prismgate.core.ir.UnifiedTool.builder().name("weather").build()))
                .toolChoice("none")
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        assertThat(body.get("toolConfig").get("functionCallingConfig").get("mode").asText())
                .isEqualTo("NONE");
    }

    @Test
    void encode_namedToolChoice_writesAllowedFunctionNames() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hi").build())).build()))
                .tools(List.of(com.banlan.prismgate.core.ir.UnifiedTool.builder().name("weather").build()))
                .toolChoice("weather")
                .build();
        JsonNode fcc = objectMapper.readTree(codec.encode(ir)).get("toolConfig").get("functionCallingConfig");
        assertThat(fcc.get("mode").asText()).isEqualTo("ANY");
        assertThat(fcc.get("allowedFunctionNames").get(0).asText()).isEqualTo("weather");
    }

    @Test
    void decode_inlineData_toImageUrlDataUri() {
        String body = "{\"contents\":[{\"role\":\"user\",\"parts\":["
                + "{\"inlineData\":{\"mimeType\":\"image/png\",\"data\":\"abc123\"}}]}]}";
        UnifiedContent c = codec.decode(body).getMessages().get(0).getContents().get(0);
        assertThat(c.getType()).isEqualTo("image_url");
        assertThat(c.getImageUrl()).isEqualTo("data:image/png;base64,abc123");
    }

    @Test
    void decode_fileData_toImageUrl() {
        String body = "{\"contents\":[{\"role\":\"user\",\"parts\":["
                + "{\"fileData\":{\"fileUri\":\"https://example.com/a.png\",\"mimeType\":\"image/png\"}}]}]}";
        UnifiedContent c = codec.decode(body).getMessages().get(0).getContents().get(0);
        assertThat(c.getType()).isEqualTo("image_url");
        assertThat(c.getImageUrl()).isEqualTo("https://example.com/a.png");
    }
}
