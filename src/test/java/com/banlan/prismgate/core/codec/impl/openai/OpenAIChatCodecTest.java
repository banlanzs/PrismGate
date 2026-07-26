package com.banlan.prismgate.core.codec.impl.openai;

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

class OpenAIChatCodecTest {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OpenAIChatCodec codec = new OpenAIChatCodec(objectMapper);

    @Test
    void decode_textMessage() {
        String body = "{\"model\":\"gpt-4o-mini\",\"messages\":"
                + "[{\"role\":\"system\",\"content\":\"你是助手\"},"
                + "{\"role\":\"user\",\"content\":\"hi\"}],"
                + "\"temperature\":0.7,\"max_tokens\":100,\"stream\":false}";
        UnifiedChatRequest ir = codec.decode(body);

        assertThat(ir.getModel()).isEqualTo("gpt-4o-mini");
        assertThat(ir.getMessages()).hasSize(2);
        assertThat(ir.getMessages().get(0).getRole()).isEqualTo("system");
        assertThat(ir.getMessages().get(0).getContents().get(0).getType()).isEqualTo("text");
        assertThat(ir.getMessages().get(0).getContents().get(0).getText()).isEqualTo("你是助手");
        assertThat(ir.getMessages().get(1).getRole()).isEqualTo("user");
        assertThat(ir.getMessages().get(1).getContents().get(0).getText()).isEqualTo("hi");
        assertThat(ir.getConfig().getTemperature()).isEqualTo(0.7);
        assertThat(ir.getConfig().getMaxTokens()).isEqualTo(100);
        assertThat(ir.isStream()).isFalse();
    }

    @Test
    void decode_contentArray_textPart() {
        String body = "{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":"
                + "[{\"type\":\"text\",\"text\":\"hello\"}]}]}";
        UnifiedChatRequest ir = codec.decode(body);
        assertThat(ir.getMessages().get(0).getContents().get(0).getText()).isEqualTo("hello");
    }

    @Test
    void decode_missingConfig_returnsNullConfig() {
        String body = "{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}";
        UnifiedChatRequest ir = codec.decode(body);
        assertThat(ir.getConfig()).isNull();
    }

    @Test
    void encodeClient_buildsOpenAiResponse() throws Exception {
        UnifiedChatResponse resp = UnifiedChatResponse.builder()
                .message(UnifiedMessage.builder()
                        .role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hello").build()))
                        .build())
                .finishReason("stop")
                .usage(UnifiedUsage.builder()
                        .promptTokens(10).completionTokens(20).totalTokens(30).build())
                .build();

        Object result = codec.encodeClient(resp);
        JsonNode node = objectMapper.valueToTree(result);

        assertThat(node.get("object").asText()).isEqualTo("chat.completion");
        assertThat(node.get("choices").get(0).get("message").get("role").asText()).isEqualTo("assistant");
        assertThat(node.get("choices").get(0).get("message").get("content").asText()).isEqualTo("hello");
        assertThat(node.get("choices").get(0).get("finish_reason").asText()).isEqualTo("stop");
        assertThat(node.get("usage").get("prompt_tokens").asInt()).isEqualTo(10);
        assertThat(node.get("usage").get("completion_tokens").asInt()).isEqualTo(20);
        assertThat(node.get("usage").get("total_tokens").asInt()).isEqualTo(30);
    }

    @Test
    void encodeClient_nullUsage_omitsUsage() {
        UnifiedChatResponse resp = UnifiedChatResponse.builder()
                .message(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("text").text("x").build())).build())
                .finishReason("stop").build();
        JsonNode node = objectMapper.valueToTree(codec.encodeClient(resp));
        assertThat(node.has("usage")).isFalse();
    }

    @Test
    void encode_systemInMessages_contentString() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("gpt-4o-mini")
                .messages(List.of(
                        UnifiedMessage.builder().role("system")
                                .contents(List.of(UnifiedContent.builder().type("text").text("be terse").build())).build(),
                        UnifiedMessage.builder().role("user")
                                .contents(List.of(UnifiedContent.builder().type("text").text("hi").build())).build()))
                .config(UnifiedGenerationConfig.builder().maxTokens(50).temperature(0.5).build())
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));

        assertThat(body.get("model").asText()).isEqualTo("gpt-4o-mini");
        // OpenAI: system 放 messages, 不抽顶层
        assertThat(body.get("messages").size()).isEqualTo(2);
        assertThat(body.get("messages").get(0).get("role").asText()).isEqualTo("system");
        // content 是 string 不是 array
        assertThat(body.get("messages").get(0).get("content").isTextual()).isTrue();
        assertThat(body.get("messages").get(0).get("content").asText()).isEqualTo("be terse");
        assertThat(body.get("messages").get(1).get("content").asText()).isEqualTo("hi");
        assertThat(body.get("max_tokens").asInt()).isEqualTo(50);
        assertThat(body.get("temperature").asDouble()).isEqualTo(0.5);
    }

    @Test
    void decodeUpstream_mapsChoicesAndUsage() {
        String upstream = "{\"id\":\"chatcmpl-1\",\"object\":\"chat.completion\","
                + "\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"hello\"},"
                + "\"finish_reason\":\"stop\"}],"
                + "\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":10,\"total_tokens\":15}}";
        UnifiedChatResponse ir = codec.decodeUpstream(upstream);

        assertThat(ir.getMessage().getRole()).isEqualTo("assistant");
        assertThat(ir.getMessage().getContents().get(0).getText()).isEqualTo("hello");
        assertThat(ir.getFinishReason()).isEqualTo("stop"); // OpenAI finish_reason 直传
        assertThat(ir.getUsage().getPromptTokens()).isEqualTo(5);
        assertThat(ir.getUsage().getCompletionTokens()).isEqualTo(10);
        assertThat(ir.getUsage().getTotalTokens()).isEqualTo(15);
    }

    @Test
    void decodeUpstream_lengthFinishReason() {
        String upstream = "{\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"x\"},"
                + "\"finish_reason\":\"length\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":2,\"total_tokens\":3}}";
        assertThat(codec.decodeUpstream(upstream).getFinishReason()).isEqualTo("length");
    }

    @Test
    void decodeUpstream_mapsCachedPromptTokens() {
        String upstream = """
                {"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
                 "usage":{"prompt_tokens":258736,"completion_tokens":3568,"total_tokens":262304,
                 "prompt_tokens_details":{"cached_tokens":253167}}}
                """;
        UnifiedUsage usage = codec.decodeUpstream(upstream).getUsage();

        assertThat(usage.getCacheReadTokens()).isEqualTo(253167);
        assertThat(usage.getCacheWriteTokens()).isZero();
    }

    @Test
    void decode_toolCalls_argumentsStringParsed() {
        // OpenAI tool_calls.arguments 是 JSON 字符串, decode 时二次解析成对象
        String body = "{\"model\":\"m\",\"messages\":[{\"role\":\"assistant\",\"tool_calls\":"
                + "[{\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"weather\","
                + "\"arguments\":\"{\\\"city\\\":\\\"BJ\\\"}\"}}]}],"
                + "\"tools\":[{\"type\":\"function\",\"function\":{\"name\":\"weather\","
                + "\"description\":\"get weather\",\"parameters\":{\"type\":\"object\"}}}]}";
        UnifiedChatRequest ir = codec.decode(body);

        // tools 解析
        assertThat(ir.getTools()).hasSize(1);
        assertThat(ir.getTools().get(0).getName()).isEqualTo("weather");
        assertThat(ir.getTools().get(0).getDescription()).isEqualTo("get weather");
        // tool_calls -> IR tool_use, arguments 二次解析成对象
        UnifiedContent tu = ir.getMessages().get(0).getContents().get(0);
        assertThat(tu.getType()).isEqualTo("tool_use");
        assertThat(tu.getToolCallId()).isEqualTo("call_1");
        assertThat(tu.getToolName()).isEqualTo("weather");
        assertThat(tu.getToolInput()).isInstanceOf(java.util.Map.class);
        assertThat(((java.util.Map<?, ?>) tu.getToolInput()).get("city")).isEqualTo("BJ");
    }

    @Test
    void decode_toolMessage_toToolResult() {
        String body = "{\"model\":\"m\",\"messages\":[{\"role\":\"tool\",\"tool_call_id\":\"call_1\","
                + "\"content\":\"{\\\"temp\\\":25}\"}]}";
        UnifiedChatRequest ir = codec.decode(body);
        UnifiedContent tr = ir.getMessages().get(0).getContents().get(0);
        assertThat(tr.getType()).isEqualTo("tool_result");
        assertThat(tr.getToolCallId()).isEqualTo("call_1");
        assertThat(((java.util.Map<?, ?>) tr.getToolInput()).get("temp")).isEqualTo(25);
    }

    @Test
    void encode_toolCalls_argumentsSerializedToString() throws Exception {
        // IR tool_use -> OpenAI tool_calls, arguments 序列化成 JSON 字符串
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("tool_use")
                                .toolCallId("call_1").toolName("weather")
                                .toolInput(java.util.Map.of("city", "BJ")).build())).build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        JsonNode tc = body.get("messages").get(0).get("tool_calls").get(0);
        assertThat(tc.get("id").asText()).isEqualTo("call_1");
        assertThat(tc.get("function").get("name").asText()).isEqualTo("weather");
        // arguments 必须是字符串 (非对象)
        assertThat(tc.get("function").get("arguments").isTextual()).isTrue();
        JsonNode args = objectMapper.readTree(tc.get("function").get("arguments").asText());
        assertThat(args.get("city").asText()).isEqualTo("BJ");
        // assistant 调工具时 content 设 null
        assertThat(body.get("messages").get(0).get("content").isNull()).isTrue();
    }

    @Test
    void encode_toolResultMessage() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("tool_result")
                                .toolCallId("call_1").toolInput(java.util.Map.of("temp", 25)).build())).build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        JsonNode msg = body.get("messages").get(0);
        // role:tool + tool_call_id + content
        assertThat(msg.get("role").asText()).isEqualTo("tool");
        assertThat(msg.get("tool_call_id").asText()).isEqualTo("call_1");
        assertThat(msg.get("content").asText()).contains("temp");
    }

    @Test
    void encodeClient_toolUseToToolCalls() throws Exception {
        UnifiedChatResponse resp = UnifiedChatResponse.builder()
                .message(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("tool_use")
                                .toolCallId("call_1").toolName("weather")
                                .toolInput(java.util.Map.of("city", "BJ")).build())).build())
                .finishReason("tool_calls").build();
        JsonNode node = objectMapper.valueToTree(codec.encodeClient(resp));
        JsonNode tc = node.get("choices").get(0).get("message").get("tool_calls").get(0);
        assertThat(tc.get("id").asText()).isEqualTo("call_1");
        assertThat(tc.get("function").get("name").asText()).isEqualTo("weather");
        assertThat(tc.get("function").get("arguments").isTextual()).isTrue();
        assertThat(node.get("choices").get(0).get("finish_reason").asText()).isEqualTo("tool_calls");
    }

    @Test
    void decodeUpstream_toolCalls() {
        String upstream = "{\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":null,"
                + "\"tool_calls\":[{\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"weather\","
                + "\"arguments\":\"{\\\"city\\\":\\\"BJ\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}";
        UnifiedChatResponse ir = codec.decodeUpstream(upstream);
        UnifiedContent tu = ir.getMessage().getContents().get(0);
        assertThat(tu.getType()).isEqualTo("tool_use");
        assertThat(tu.getToolCallId()).isEqualTo("call_1");
        assertThat(((java.util.Map<?, ?>) tu.getToolInput()).get("city")).isEqualTo("BJ");
        assertThat(ir.getFinishReason()).isEqualTo("tool_calls");
    }

    @Test
    void encode_toolsMissingParameters_defaultsToEmptyObjectSchema() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hi").build())).build()))
                .tools(List.of(
                        com.banlan.prismgate.core.ir.UnifiedTool.builder().name("ns_tool").description("no schema").build(),
                        com.banlan.prismgate.core.ir.UnifiedTool.builder().name(null).build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        assertThat(body.get("tools")).hasSize(1);
        JsonNode fn = body.get("tools").get(0).get("function");
        assertThat(fn.get("name").asText()).isEqualTo("ns_tool");
        assertThat(fn.get("parameters").get("type").asText()).isEqualTo("object");
        assertThat(fn.get("parameters").get("properties").isObject()).isTrue();
    }

    @Test
    void encode_multimodalContent_emitsOpenAiContentParts() throws Exception {
        // 官方 Chat：user content 可为 text + image_url parts 数组
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("gpt-4o")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(
                                UnifiedContent.builder().type("text").text("what is this?").build(),
                                UnifiedContent.builder().type("image_url")
                                        .imageUrl("https://example.com/a.png").build()))
                        .build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        JsonNode content = body.get("messages").get(0).get("content");
        assertThat(content.isArray()).isTrue();
        assertThat(content.get(0).get("type").asText()).isEqualTo("text");
        assertThat(content.get(0).get("text").asText()).isEqualTo("what is this?");
        assertThat(content.get(1).get("type").asText()).isEqualTo("image_url");
        assertThat(content.get(1).get("image_url").get("url").asText()).isEqualTo("https://example.com/a.png");
    }

    @Test
    void encode_textOnly_stillUsesStringContent() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hi").build())).build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        assertThat(body.get("messages").get(0).get("content").isTextual()).isTrue();
        assertThat(body.get("messages").get(0).get("content").asText()).isEqualTo("hi");
    }

    @Test
    void decodeUpstream_contentFilter_mapsToSafety() {
        // 官方 finish_reason 含 content_filter；跨协议 IR 规范为 safety
        String upstream = "{\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"\"},"
                + "\"finish_reason\":\"content_filter\"}]}";
        assertThat(codec.decodeUpstream(upstream).getFinishReason()).isEqualTo("safety");
    }

    @Test
    void encodeClient_safety_mapsToContentFilter() {
        UnifiedChatResponse resp = UnifiedChatResponse.builder()
                .message(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("text").text("").build())).build())
                .finishReason("safety").build();
        JsonNode node = objectMapper.valueToTree(codec.encodeClient(resp));
        assertThat(node.get("choices").get(0).get("finish_reason").asText()).isEqualTo("content_filter");
    }

    @Test
    void decode_toolChoiceObject_namedFunction() {
        // 官方 tool_choice 可为 {"type":"function","function":{"name":"weather"}}
        String body = "{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}],"
                + "\"tool_choice\":{\"type\":\"function\",\"function\":{\"name\":\"weather\"}}}";
        UnifiedChatRequest ir = codec.decode(body);
        assertThat(ir.getToolChoice()).isEqualTo("weather");
    }

    @Test
    void decode_toolChoiceObject_none() {
        String body = "{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}],"
                + "\"tool_choice\":{\"type\":\"none\"}}";
        assertThat(codec.decode(body).getToolChoice()).isEqualTo("none");
    }

    @Test
    void decode_maxCompletionTokens_preferredOverMaxTokens() {
        // 新模型官方推荐 max_completion_tokens；与 max_tokens 并存时优先前者
        String body = "{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}],"
                + "\"max_tokens\":50,\"max_completion_tokens\":200}";
        assertThat(codec.decode(body).getConfig().getMaxTokens()).isEqualTo(200);
    }

    @Test
    void decode_maxCompletionTokens_alone() {
        String body = "{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}],"
                + "\"max_completion_tokens\":128}";
        assertThat(codec.decode(body).getConfig().getMaxTokens()).isEqualTo(128);
    }
}
