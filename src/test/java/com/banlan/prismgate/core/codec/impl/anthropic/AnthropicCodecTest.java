package com.banlan.prismgate.core.codec.impl.anthropic;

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

class AnthropicCodecTest {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final AnthropicCodec codec = new AnthropicCodec(objectMapper);

    @Test
    void encode_systemExtractedToTopLevel() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("claude-3-5-sonnet")
                .messages(List.of(
                        UnifiedMessage.builder().role("system")
                                .contents(List.of(UnifiedContent.builder().type("text").text("你是助手").build())).build(),
                        UnifiedMessage.builder().role("user")
                                .contents(List.of(UnifiedContent.builder().type("text").text("hi").build())).build()))
                .build();

        JsonNode body = objectMapper.readTree(codec.encode(ir));

        assertThat(body.get("model").asText()).isEqualTo("claude-3-5-sonnet");
        assertThat(body.get("system").asText()).isEqualTo("你是助手");
        assertThat(body.get("messages").size()).isEqualTo(1);
        assertThat(body.get("messages").get(0).get("role").asText()).isEqualTo("user");
        assertThat(body.get("messages").get(0).get("content").get(0).get("type").asText()).isEqualTo("text");
        assertThat(body.get("messages").get(0).get("content").get(0).get("text").asText()).isEqualTo("hi");
    }

    @Test
    void encode_maxTokensUsesGatewayDefault_whenClientOmitsLimit() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text("x").build())).build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        assertThat(body.get("max_tokens").asInt()).isEqualTo(32000);
    }

    @Test
    void encode_maxTokensFromConfig() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text("x").build())).build()))
                .config(UnifiedGenerationConfig.builder().maxTokens(500).temperature(0.5)
                        .stop(List.of("END")).build())
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        assertThat(body.get("max_tokens").asInt()).isEqualTo(500);
        assertThat(body.get("temperature").asDouble()).isEqualTo(0.5);
        assertThat(body.get("stop_sequences").get(0).asText()).isEqualTo("END");
    }

    @Test
    void encode_noSystem_omitsSystemField() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text("x").build())).build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        assertThat(body.has("system")).isFalse();
    }

    @Test
    void decodeUpstream_mapsStopReasonAndUsage() throws Exception {
        String upstream = "{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\","
                + "\"content\":[{\"type\":\"text\",\"text\":\"hello\"}],"
                + "\"model\":\"claude-3-5-sonnet\",\"stop_reason\":\"end_turn\","
                + "\"usage\":{\"input_tokens\":10,\"output_tokens\":20}}";
        UnifiedChatResponse ir = codec.decodeUpstream(upstream);

        assertThat(ir.getMessage().getRole()).isEqualTo("assistant");
        assertThat(ir.getMessage().getContents().get(0).getText()).isEqualTo("hello");
        assertThat(ir.getFinishReason()).isEqualTo("stop"); // end_turn -> stop
        assertThat(ir.getUsage().getPromptTokens()).isEqualTo(10);
        assertThat(ir.getUsage().getCompletionTokens()).isEqualTo(20);
        assertThat(ir.getUsage().getTotalTokens()).isEqualTo(30);
    }

    @Test
    void decodeUpstream_maxTokensMappedToLength() throws Exception {
        String upstream = "{\"content\":[{\"type\":\"text\",\"text\":\"x\"}],"
                + "\"stop_reason\":\"max_tokens\",\"usage\":{\"input_tokens\":1,\"output_tokens\":2}}";
        UnifiedChatResponse ir = codec.decodeUpstream(upstream);
        assertThat(ir.getFinishReason()).isEqualTo("length");
    }

    @Test
    void decode_topLevelSystemMovedToMessages() {
        String body = "{\"model\":\"claude-3-5-sonnet\",\"max_tokens\":100,\"system\":\"be terse\","
                + "\"messages\":[{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"hi\"}]}],"
                + "\"temperature\":0.5,\"stream\":false}";
        UnifiedChatRequest ir = codec.decode(body);

        assertThat(ir.getModel()).isEqualTo("claude-3-5-sonnet");
        // 顶层 system -> messages[role=system]
        assertThat(ir.getMessages()).hasSize(2);
        assertThat(ir.getMessages().get(0).getRole()).isEqualTo("system");
        assertThat(ir.getMessages().get(0).getContents().get(0).getText()).isEqualTo("be terse");
        assertThat(ir.getMessages().get(1).getRole()).isEqualTo("user");
        assertThat(ir.getMessages().get(1).getContents().get(0).getText()).isEqualTo("hi");
        assertThat(ir.getConfig().getMaxTokens()).isEqualTo(100);
        assertThat(ir.getConfig().getTemperature()).isEqualTo(0.5);
        assertThat(ir.isStream()).isFalse();
    }

    @Test
    void decode_stringContent() {
        // Anthropic content 也可能是 string (非 blocks)
        String body = "{\"model\":\"m\",\"max_tokens\":10,\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}";
        UnifiedChatRequest ir = codec.decode(body);
        assertThat(ir.getMessages().get(0).getContents().get(0).getText()).isEqualTo("hi");
    }

    @Test
    void decode_stopSequencesToConfig() {
        String body = "{\"model\":\"m\",\"max_tokens\":10,\"stop_sequences\":[\"END\",\"STOP\"],"
                + "\"messages\":[{\"role\":\"user\",\"content\":\"x\"}]}";
        UnifiedChatRequest ir = codec.decode(body);
        assertThat(ir.getConfig().getStop()).containsExactly("END", "STOP");
    }

    @Test
    void encodeClient_buildsAnthropicResponse() throws Exception {
        UnifiedChatResponse resp = UnifiedChatResponse.builder()
                .message(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hello").build())).build())
                .finishReason("stop")
                .usage(UnifiedUsage.builder()
                        .promptTokens(10).completionTokens(20).totalTokens(30).build())
                .build();
        JsonNode node = objectMapper.valueToTree(codec.encodeClient(resp));

        assertThat(node.get("type").asText()).isEqualTo("message");
        assertThat(node.get("role").asText()).isEqualTo("assistant");
        assertThat(node.get("content").get(0).get("type").asText()).isEqualTo("text");
        assertThat(node.get("content").get(0).get("text").asText()).isEqualTo("hello");
        // stop 反向映射: stop -> end_turn
        assertThat(node.get("stop_reason").asText()).isEqualTo("end_turn");
        assertThat(node.get("usage").get("input_tokens").asInt()).isEqualTo(10);
        assertThat(node.get("usage").get("output_tokens").asInt()).isEqualTo(20);
    }

    @Test
    void encodeClient_lengthMapsToMaxTokens() {
        UnifiedChatResponse resp = UnifiedChatResponse.builder()
                .message(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("text").text("x").build())).build())
                .finishReason("length").build();
        JsonNode node = objectMapper.valueToTree(codec.encodeClient(resp));
        assertThat(node.get("stop_reason").asText()).isEqualTo("max_tokens");
    }

    @Test
    void decode_toolUseBlock_inputIsObject() {
        // Anthropic input 是对象 (非字符串), 与 OpenAI arguments 不同
        String body = "{\"model\":\"m\",\"max_tokens\":100,\"messages\":[{\"role\":\"assistant\","
                + "\"content\":[{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"weather\","
                + "\"input\":{\"city\":\"BJ\"}}]}],"
                + "\"tools\":[{\"name\":\"weather\",\"description\":\"get weather\","
                + "\"input_schema\":{\"type\":\"object\"}}]}";
        UnifiedChatRequest ir = codec.decode(body);
        assertThat(ir.getTools()).hasSize(1);
        assertThat(ir.getTools().get(0).getInputSchema()).isNotNull();
        UnifiedContent tu = ir.getMessages().get(0).getContents().get(0);
        assertThat(tu.getType()).isEqualTo("tool_use");
        assertThat(tu.getToolCallId()).isEqualTo("toolu_1");
        assertThat(tu.getToolName()).isEqualTo("weather");
        // input 直接是对象, 无需二次解析
        assertThat(((java.util.Map<?, ?>) tu.getToolInput()).get("city")).isEqualTo("BJ");
    }

    @Test
    void decode_toolResultBlock() {
        String body = "{\"model\":\"m\",\"max_tokens\":100,\"messages\":[{\"role\":\"user\","
                + "\"content\":[{\"type\":\"tool_result\",\"tool_use_id\":\"toolu_1\","
                + "\"content\":{\"temp\":25}}]}]}";
        UnifiedChatRequest ir = codec.decode(body);
        UnifiedContent tr = ir.getMessages().get(0).getContents().get(0);
        assertThat(tr.getType()).isEqualTo("tool_result");
        assertThat(tr.getToolCallId()).isEqualTo("toolu_1");
        assertThat(((java.util.Map<?, ?>) tr.getToolInput()).get("temp")).isEqualTo(25);
    }

    @Test
    void encode_toolUseBlock() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("tool_use")
                                .toolCallId("toolu_1").toolName("weather")
                                .toolInput(java.util.Map.of("city", "BJ")).build())).build()))
                .tools(List.of(com.banlan.prismgate.core.ir.UnifiedTool.builder()
                        .name("weather").inputSchema(java.util.Map.of("type", "object")).build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        // tools[].input_schema
        assertThat(body.get("tools").get(0).get("input_schema").get("type").asText()).isEqualTo("object");
        // tool_use block
        JsonNode block = body.get("messages").get(0).get("content").get(0);
        assertThat(block.get("type").asText()).isEqualTo("tool_use");
        assertThat(block.get("id").asText()).isEqualTo("toolu_1");
        assertThat(block.get("name").asText()).isEqualTo("weather");
        // input 是对象 (非字符串)
        assertThat(block.get("input").isObject()).isTrue();
        assertThat(block.get("input").get("city").asText()).isEqualTo("BJ");
    }

    @Test
    void decodeUpstream_toolUseBlock() {
        String upstream = "{\"content\":[{\"type\":\"text\",\"text\":\"thinking\"},"
                + "{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"weather\","
                + "\"input\":{\"city\":\"BJ\"}}],\"stop_reason\":\"tool_use\","
                + "\"usage\":{\"input_tokens\":10,\"output_tokens\":20}}";
        UnifiedChatResponse ir = codec.decodeUpstream(upstream);
        UnifiedContent tu = ir.getMessage().getContents().get(1);
        assertThat(tu.getType()).isEqualTo("tool_use");
        assertThat(tu.getToolCallId()).isEqualTo("toolu_1");
        assertThat(((java.util.Map<?, ?>) tu.getToolInput()).get("city")).isEqualTo("BJ");
        // tool_use -> stop_reason "tool_use" -> IR finish_reason "tool_calls"
        assertThat(ir.getFinishReason()).isEqualTo("tool_calls");
    }

    @Test
    void encodeClient_toolUseBlock() throws Exception {
        UnifiedChatResponse resp = UnifiedChatResponse.builder()
                .message(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("tool_use")
                                .toolCallId("toolu_1").toolName("weather")
                                .toolInput(java.util.Map.of("city", "BJ")).build())).build())
                .finishReason("tool_calls").build();
        JsonNode node = objectMapper.valueToTree(codec.encodeClient(resp));
        JsonNode block = node.get("content").get(0);
        assertThat(block.get("type").asText()).isEqualTo("tool_use");
        assertThat(block.get("id").asText()).isEqualTo("toolu_1");
        assertThat(block.get("input").isObject()).isTrue();
        assertThat(node.get("stop_reason").asText()).isEqualTo("tool_use");
    }

    @Test
    void decodeUpstream_mapsCacheUsageIntoTotalInput() {
        String upstream = """
                {
                  "content": [{"type": "text", "text": "ok"}],
                  "stop_reason": "end_turn",
                  "usage": {
                    "input_tokens": 2,
                    "cache_read_input_tokens": 253167,
                    "cache_creation_input_tokens": 5567,
                    "output_tokens": 3568
                  }
                }
                """;
        UnifiedUsage usage = codec.decodeUpstream(upstream).getUsage();

        assertThat(usage.getPromptTokens()).isEqualTo(258736);
        assertThat(usage.getCompletionTokens()).isEqualTo(3568);
        assertThat(usage.getTotalTokens()).isEqualTo(262304);
        assertThat(usage.getCacheReadTokens()).isEqualTo(253167);
        assertThat(usage.getCacheWriteTokens()).isEqualTo(5567);
    }

    @Test
    void encodeClient_doesNotCountCacheTokensTwice() {
        UnifiedChatResponse response = UnifiedChatResponse.builder()
                .usage(UnifiedUsage.builder()
                        .promptTokens(258736)
                        .completionTokens(3568)
                        .totalTokens(262304)
                        .cacheReadTokens(253167)
                        .cacheWriteTokens(5567)
                        .build())
                .build();

        JsonNode usage = objectMapper.valueToTree(codec.encodeClient(response)).path("usage");

        assertThat(usage.path("input_tokens").asInt()).isEqualTo(2);
        assertThat(usage.path("cache_read_input_tokens").asInt()).isEqualTo(253167);
        assertThat(usage.path("cache_creation_input_tokens").asInt()).isEqualTo(5567);
    }

    @Test
    void encode_toolChoiceStringMappedToObject() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hi").build())).build()))
                .tools(List.of(com.banlan.prismgate.core.ir.UnifiedTool.builder()
                        .name("weather").build()))
                .toolChoice("auto")
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        // Anthropic 要求对象，不能是字符串 "auto"
        assertThat(body.get("tool_choice").isObject()).isTrue();
        assertThat(body.get("tool_choice").get("type").asText()).isEqualTo("auto");
        // 缺 input_schema 时补空 object
        assertThat(body.get("tools").get(0).get("input_schema").get("type").asText()).isEqualTo("object");
    }

    @Test
    void encode_toolChoiceRequiredMappedToAny() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hi").build())).build()))
                .toolChoice("required")
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        assertThat(body.get("tool_choice").get("type").asText()).isEqualTo("any");
    }

    @Test
    void encode_skipsToolsWithBlankName() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hi").build())).build()))
                .tools(List.of(
                        com.banlan.prismgate.core.ir.UnifiedTool.builder().name(null).build(),
                        com.banlan.prismgate.core.ir.UnifiedTool.builder().name("weather").build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        assertThat(body.get("tools")).hasSize(1);
        assertThat(body.get("tools").get(0).get("name").asText()).isEqualTo("weather");
    }

    @Test
    void encode_toolResultFromToolRole_usesUserMessage() throws Exception {
        // 官方 Messages：tool_result 在 user 消息 content blocks 中，无 role=tool
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("tool")
                        .contents(List.of(UnifiedContent.builder().type("tool_result")
                                .toolCallId("toolu_1").toolInput("25C").build())).build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        JsonNode msg = body.get("messages").get(0);
        assertThat(msg.get("role").asText()).isEqualTo("user");
        assertThat(msg.get("content").get(0).get("type").asText()).isEqualTo("tool_result");
        assertThat(msg.get("content").get(0).get("tool_use_id").asText()).isEqualTo("toolu_1");
    }

    @Test
    void encode_imageUrl_toAnthropicImageBlock() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(
                                UnifiedContent.builder().type("text").text("see").build(),
                                UnifiedContent.builder().type("image_url")
                                        .imageUrl("https://example.com/a.png").build()))
                        .build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        JsonNode blocks = body.get("messages").get(0).get("content");
        assertThat(blocks.get(0).get("type").asText()).isEqualTo("text");
        assertThat(blocks.get(1).get("type").asText()).isEqualTo("image");
        assertThat(blocks.get(1).get("source").get("type").asText()).isEqualTo("url");
        assertThat(blocks.get(1).get("source").get("url").asText()).isEqualTo("https://example.com/a.png");
    }

    @Test
    void encode_imageUrl_base64DataUri() throws Exception {
        String dataUri = "data:image/png;base64,iVBORw0KGgo=";
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("image_url")
                                .imageUrl(dataUri).build())).build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        JsonNode src = body.get("messages").get(0).get("content").get(0).get("source");
        assertThat(src.get("type").asText()).isEqualTo("base64");
        assertThat(src.get("media_type").asText()).isEqualTo("image/png");
        assertThat(src.get("data").asText()).isEqualTo("iVBORw0KGgo=");
    }

    @Test
    void decode_toolChoiceObject() {
        String body = "{\"model\":\"m\",\"max_tokens\":10,\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}],"
                + "\"tool_choice\":{\"type\":\"tool\",\"name\":\"weather\"}}";
        assertThat(codec.decode(body).getToolChoice()).isEqualTo("weather");
    }

    @Test
    void encodeClient_safety_mapsToEndTurn() {
        UnifiedChatResponse resp = UnifiedChatResponse.builder()
                .message(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("text").text("").build())).build())
                .finishReason("safety").build();
        JsonNode node = objectMapper.valueToTree(codec.encodeClient(resp));
        assertThat(node.get("stop_reason").asText()).isEqualTo("end_turn");
    }

    @Test
    void decode_imageUrlBlock() {
        String body = "{\"model\":\"m\",\"max_tokens\":10,\"messages\":[{\"role\":\"user\",\"content\":["
                + "{\"type\":\"image\",\"source\":{\"type\":\"url\",\"url\":\"https://example.com/a.png\"}},"
                + "{\"type\":\"text\",\"text\":\"see\"}]}]}";
        List<UnifiedContent> contents = codec.decode(body).getMessages().get(0).getContents();
        assertThat(contents.get(0).getType()).isEqualTo("image_url");
        assertThat(contents.get(0).getImageUrl()).isEqualTo("https://example.com/a.png");
        assertThat(contents.get(1).getText()).isEqualTo("see");
    }

    @Test
    void decode_imageBase64Block() {
        String body = "{\"model\":\"m\",\"max_tokens\":10,\"messages\":[{\"role\":\"user\",\"content\":["
                + "{\"type\":\"image\",\"source\":{\"type\":\"base64\",\"media_type\":\"image/jpeg\","
                + "\"data\":\"/9j/4AAQ=\"}}]}]}";
        UnifiedContent c = codec.decode(body).getMessages().get(0).getContents().get(0);
        assertThat(c.getType()).isEqualTo("image_url");
        assertThat(c.getImageUrl()).isEqualTo("data:image/jpeg;base64,/9j/4AAQ=");
    }
}
