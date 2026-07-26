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

/**
 * OpenAIResponsesCodec 单元测试.
 * 覆盖 decode/encode/decodeUpstream/encodeClient 四方法, 跟 OpenAIChatCodecTest 模式.
 */
class OpenAIResponsesCodecTest {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OpenAIResponsesCodec codec = new OpenAIResponsesCodec(objectMapper);

    // ===== decode =====

    @Test
    void decode_inputString_toSingleUserMessage() {
        String body = "{\"model\":\"gpt-4o-mini\",\"input\":\"hi\","
                + "\"max_output_tokens\":100,\"temperature\":0.7}";
        UnifiedChatRequest ir = codec.decode(body);

        assertThat(ir.getModel()).isEqualTo("gpt-4o-mini");
        assertThat(ir.getMessages()).hasSize(1);
        assertThat(ir.getMessages().get(0).getRole()).isEqualTo("user");
        assertThat(ir.getMessages().get(0).getContents().get(0).getType()).isEqualTo("text");
        assertThat(ir.getMessages().get(0).getContents().get(0).getText()).isEqualTo("hi");
        // max_output_tokens -> config.maxTokens
        assertThat(ir.getConfig().getMaxTokens()).isEqualTo(100);
        assertThat(ir.getConfig().getTemperature()).isEqualTo(0.7);
    }

    @Test
    void decode_instructions_toSystemMessage() {
        String body = "{\"model\":\"m\",\"instructions\":\"be terse\",\"input\":\"hi\"}";
        UnifiedChatRequest ir = codec.decode(body);

        assertThat(ir.getMessages()).hasSize(2);
        assertThat(ir.getMessages().get(0).getRole()).isEqualTo("system");
        assertThat(ir.getMessages().get(0).getContents().get(0).getText()).isEqualTo("be terse");
        assertThat(ir.getMessages().get(1).getRole()).isEqualTo("user");
    }

    @Test
    void decode_inputArray_easyInputMessage() {
        // EasyInputMessage: {role, content: string} (无 type 字段)
        String body = "{\"model\":\"m\",\"input\":["
                + "{\"role\":\"user\",\"content\":\"hello\"},"
                + "{\"role\":\"assistant\",\"content\":\"hi there\"}]}";
        UnifiedChatRequest ir = codec.decode(body);

        assertThat(ir.getMessages()).hasSize(2);
        assertThat(ir.getMessages().get(0).getRole()).isEqualTo("user");
        assertThat(ir.getMessages().get(0).getContents().get(0).getText()).isEqualTo("hello");
        assertThat(ir.getMessages().get(1).getRole()).isEqualTo("assistant");
        assertThat(ir.getMessages().get(1).getContents().get(0).getText()).isEqualTo("hi there");
    }

    @Test
    void decode_inputArray_structuredMessage_inputTextPart() {
        String body = "{\"model\":\"m\",\"input\":[{\"type\":\"message\",\"role\":\"user\","
                + "\"content\":[{\"type\":\"input_text\",\"text\":\"hello\"}]}]}";
        UnifiedChatRequest ir = codec.decode(body);
        assertThat(ir.getMessages().get(0).getContents().get(0).getText()).isEqualTo("hello");
    }

    @Test
    void decode_tools_flatStructure() {
        // Responses tools 扁平: {type:"function", name, parameters} (非嵌套 function.name)
        String body = "{\"model\":\"m\",\"input\":\"hi\",\"tools\":["
                + "{\"type\":\"function\",\"name\":\"weather\",\"description\":\"get weather\","
                + "\"parameters\":{\"type\":\"object\"}}]}";
        UnifiedChatRequest ir = codec.decode(body);

        assertThat(ir.getTools()).hasSize(1);
        assertThat(ir.getTools().get(0).getName()).isEqualTo("weather");
        assertThat(ir.getTools().get(0).getDescription()).isEqualTo("get weather");
        assertThat(ir.getTools().get(0).getInputSchema()).isInstanceOf(java.util.Map.class);
    }

    @Test
    void decode_functionCallOutput_toToolResult() {
        String body = "{\"model\":\"m\",\"input\":["
                + "{\"type\":\"function_call_output\",\"call_id\":\"call_1\",\"output\":\"{\\\"temp\\\":25}\"}]}";
        UnifiedChatRequest ir = codec.decode(body);

        UnifiedContent tr = ir.getMessages().get(0).getContents().get(0);
        assertThat(tr.getType()).isEqualTo("tool_result");
        assertThat(tr.getToolCallId()).isEqualTo("call_1");
        assertThat(((java.util.Map<?, ?>) tr.getToolInput()).get("temp")).isEqualTo(25);
        // role="tool" 与 OpenAIChatCodec decode role:tool 一致
        assertThat(ir.getMessages().get(0).getRole()).isEqualTo("tool");
    }

    @Test
    void decode_functionCall_toToolUse() {
        String body = "{\"model\":\"m\",\"input\":["
                + "{\"type\":\"function_call\",\"call_id\":\"call_1\",\"name\":\"weather\","
                + "\"arguments\":\"{\\\"city\\\":\\\"BJ\\\"}\"}]}";
        UnifiedChatRequest ir = codec.decode(body);

        UnifiedContent tu = ir.getMessages().get(0).getContents().get(0);
        assertThat(tu.getType()).isEqualTo("tool_use");
        assertThat(tu.getToolCallId()).isEqualTo("call_1");
        assertThat(tu.getToolName()).isEqualTo("weather");
        assertThat(((java.util.Map<?, ?>) tu.getToolInput()).get("city")).isEqualTo("BJ");
    }

    // ===== encode =====

    @Test
    void encode_systemToInstructions() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("gpt-4o-mini")
                .messages(List.of(
                        UnifiedMessage.builder().role("system")
                                .contents(List.of(UnifiedContent.builder().type("text").text("be terse").build())).build(),
                        UnifiedMessage.builder().role("user")
                                .contents(List.of(UnifiedContent.builder().type("text").text("hi").build())).build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));

        // system -> instructions (不在 input 里)
        assertThat(body.get("instructions").asText()).isEqualTo("be terse");
        assertThat(body.has("input")).isTrue();
        assertThat(body.get("input").size()).isEqualTo(1);
        assertThat(body.get("input").get(0).get("role").asText()).isEqualTo("user");
        // EasyInputMessage: content 是 string
        assertThat(body.get("input").get(0).get("content").asText()).isEqualTo("hi");
    }

    @Test
    void encode_maxTokensToMaxOutputTokens() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hi").build())).build()))
                .config(UnifiedGenerationConfig.builder().maxTokens(50).temperature(0.5).build())
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));

        // max_tokens -> max_output_tokens (字段名映射)
        assertThat(body.get("max_output_tokens").asInt()).isEqualTo(50);
        assertThat(body.get("temperature").asDouble()).isEqualTo(0.5);
        assertThat(body.has("max_tokens")).isFalse();
    }

    @Test
    void encode_toolUseToFunctionCallItem() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("tool_use")
                                .toolCallId("call_1").toolName("weather")
                                .toolInput(java.util.Map.of("city", "BJ")).build())).build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));

        // tool_use -> function_call item (扁平: call_id/name/arguments)
        JsonNode fc = body.get("input").get(0);
        assertThat(fc.get("type").asText()).isEqualTo("function_call");
        assertThat(fc.get("call_id").asText()).isEqualTo("call_1");
        assertThat(fc.get("name").asText()).isEqualTo("weather");
        // arguments 是 JSON 字符串 (二次序列化, 同 Chat)
        assertThat(fc.get("arguments").isTextual()).isTrue();
        JsonNode args = objectMapper.readTree(fc.get("arguments").asText());
        assertThat(args.get("city").asText()).isEqualTo("BJ");
    }

    @Test
    void encode_toolResultToFunctionCallOutput() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("tool")
                        .contents(List.of(UnifiedContent.builder().type("tool_result")
                                .toolCallId("call_1").toolInput(java.util.Map.of("temp", 25)).build())).build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));

        JsonNode item = body.get("input").get(0);
        assertThat(item.get("type").asText()).isEqualTo("function_call_output");
        assertThat(item.get("call_id").asText()).isEqualTo("call_1");
        // output 是结果字符串
        assertThat(item.get("output").asText()).contains("temp");
    }

    @Test
    void encode_tools_flatStructure() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hi").build())).build()))
                .tools(List.of(com.banlan.prismgate.core.ir.UnifiedTool.builder()
                        .name("weather").description("get weather")
                        .inputSchema(java.util.Map.of("type", "object")).build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));

        // tools 扁平: name 在顶层 (非 function.name)
        JsonNode tool = body.get("tools").get(0);
        assertThat(tool.get("type").asText()).isEqualTo("function");
        assertThat(tool.get("name").asText()).isEqualTo("weather");
        assertThat(tool.get("description").asText()).isEqualTo("get weather");
        assertThat(tool.has("function")).isFalse();
    }

    // ===== decodeUpstream =====

    @Test
    void decodeUpstream_messageOutput_toText() {
        String upstream = "{\"id\":\"resp_1\",\"object\":\"response\",\"status\":\"completed\","
                + "\"output\":[{\"type\":\"message\",\"id\":\"msg_1\",\"role\":\"assistant\","
                + "\"content\":[{\"type\":\"output_text\",\"text\":\"hello world\",\"annotations\":[]}]}],"
                + "\"usage\":{\"input_tokens\":5,\"output_tokens\":10,\"total_tokens\":15}}";
        UnifiedChatResponse ir = codec.decodeUpstream(upstream);

        assertThat(ir.getMessage().getRole()).isEqualTo("assistant");
        assertThat(ir.getMessage().getContents().get(0).getType()).isEqualTo("text");
        assertThat(ir.getMessage().getContents().get(0).getText()).isEqualTo("hello world");
        // status completed -> stop
        assertThat(ir.getFinishReason()).isEqualTo("stop");
        // usage 字段名映射
        assertThat(ir.getUsage().getPromptTokens()).isEqualTo(5);
        assertThat(ir.getUsage().getCompletionTokens()).isEqualTo(10);
        assertThat(ir.getUsage().getTotalTokens()).isEqualTo(15);
    }

    @Test
    void decodeUpstream_functionCall_toToolUse() {
        String upstream = "{\"status\":\"completed\",\"output\":["
                + "{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"call_1\","
                + "\"name\":\"weather\",\"arguments\":\"{\\\"city\\\":\\\"BJ\\\"}\"}],"
                + "\"usage\":{\"input_tokens\":1,\"output_tokens\":2,\"total_tokens\":3}}";
        UnifiedChatResponse ir = codec.decodeUpstream(upstream);

        UnifiedContent tu = ir.getMessage().getContents().get(0);
        assertThat(tu.getType()).isEqualTo("tool_use");
        assertThat(tu.getToolCallId()).isEqualTo("call_1");
        assertThat(tu.getToolName()).isEqualTo("weather");
        assertThat(((java.util.Map<?, ?>) tu.getToolInput()).get("city")).isEqualTo("BJ");
        // 有 function_call -> finishReason=tool_calls
        assertThat(ir.getFinishReason()).isEqualTo("tool_calls");
    }

    @Test
    void decodeUpstream_mapsCachedInputTokens() {
        String upstream = """
                {"status":"completed","output":[],
                 "usage":{"input_tokens":258736,"output_tokens":3568,"total_tokens":262304,
                 "input_tokens_details":{"cached_tokens":253167}}}
                """;
        UnifiedUsage usage = codec.decodeUpstream(upstream).getUsage();

        assertThat(usage.getCacheReadTokens()).isEqualTo(253167);
        assertThat(usage.getCacheWriteTokens()).isZero();
    }

    @Test
    void decodeUpstream_reasoningItem_skipped() {
        // reasoning item 应被跳过 (不丢其他内容)
        String upstream = "{\"status\":\"completed\",\"output\":["
                + "{\"type\":\"reasoning\",\"id\":\"rs_1\",\"summary\":[{\"type\":\"summary_text\",\"text\":\"thinking...\"}]},"
                + "{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"answer\"}]}],"
                + "\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}";
        UnifiedChatResponse ir = codec.decodeUpstream(upstream);

        // 只剩 message 的 text (reasoning 跳过)
        assertThat(ir.getMessage().getContents()).hasSize(1);
        assertThat(ir.getMessage().getContents().get(0).getText()).isEqualTo("answer");
    }

    @Test
    void decodeUpstream_incompleteStatus_mapsToLength() {
        String upstream = "{\"status\":\"incomplete\",\"incomplete_details\":{\"reason\":\"max_output_tokens\"},"
                + "\"output\":[{\"type\":\"message\",\"role\":\"assistant\","
                + "\"content\":[{\"type\":\"output_text\",\"text\":\"partial\"}]}],"
                + "\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}";
        assertThat(codec.decodeUpstream(upstream).getFinishReason()).isEqualTo("length");
    }

    // ===== encodeClient =====

    @Test
    void encodeClient_textToOutputMessage() throws Exception {
        UnifiedChatResponse resp = UnifiedChatResponse.builder()
                .message(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hello").build())).build())
                .finishReason("stop")
                .usage(UnifiedUsage.builder()
                        .promptTokens(10).completionTokens(20).totalTokens(30).build())
                .build();

        JsonNode node = objectMapper.valueToTree(codec.encodeClient(resp));

        assertThat(node.get("object").asText()).isEqualTo("response");
        assertThat(node.get("status").asText()).isEqualTo("completed");
        JsonNode msgItem = node.get("output").get(0);
        assertThat(msgItem.get("type").asText()).isEqualTo("message");
        assertThat(msgItem.get("role").asText()).isEqualTo("assistant");
        // content part type 是 output_text
        assertThat(msgItem.get("content").get(0).get("type").asText()).isEqualTo("output_text");
        assertThat(msgItem.get("content").get(0).get("text").asText()).isEqualTo("hello");
        // usage 字段名
        assertThat(node.get("usage").get("input_tokens").asInt()).isEqualTo(10);
        assertThat(node.get("usage").get("output_tokens").asInt()).isEqualTo(20);
        assertThat(node.get("usage").get("total_tokens").asInt()).isEqualTo(30);
    }

    @Test
    void encodeClient_toolUseToFunctionCallItem() throws Exception {
        UnifiedChatResponse resp = UnifiedChatResponse.builder()
                .message(UnifiedMessage.builder().role("assistant")
                        .contents(List.of(UnifiedContent.builder().type("tool_use")
                                .toolCallId("call_1").toolName("weather")
                                .toolInput(java.util.Map.of("city", "BJ")).build())).build())
                .finishReason("tool_calls").build();

        JsonNode node = objectMapper.valueToTree(codec.encodeClient(resp));

        JsonNode fc = node.get("output").get(0);
        assertThat(fc.get("type").asText()).isEqualTo("function_call");
        assertThat(fc.get("call_id").asText()).isEqualTo("call_1");
        assertThat(fc.get("name").asText()).isEqualTo("weather");
        // arguments 是字符串
        assertThat(fc.get("arguments").isTextual()).isTrue();
        JsonNode args = objectMapper.readTree(fc.get("arguments").asText());
        assertThat(args.get("city").asText()).isEqualTo("BJ");
        // finishReason=tool_calls -> status=completed (有 function_call 即可)
        assertThat(node.get("status").asText()).isEqualTo("completed");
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
    void encode_toolsMissingParameters_defaultsToEmptyObjectSchema() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hi").build())).build()))
                .tools(List.of(
                        com.banlan.prismgate.core.ir.UnifiedTool.builder().name("ns_tool").build(),
                        com.banlan.prismgate.core.ir.UnifiedTool.builder().name("").build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        assertThat(body.get("tools")).hasSize(1);
        JsonNode tool = body.get("tools").get(0);
        assertThat(tool.get("name").asText()).isEqualTo("ns_tool");
        assertThat(tool.get("parameters").get("type").asText()).isEqualTo("object");
    }

    @Test
    void encode_multimodalContent_emitsInputImageParts() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("gpt-4o")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(
                                UnifiedContent.builder().type("text").text("what?").build(),
                                UnifiedContent.builder().type("image_url")
                                        .imageUrl("https://example.com/a.png").build()))
                        .build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        JsonNode content = body.get("input").get(0).get("content");
        assertThat(content.isArray()).isTrue();
        assertThat(content.get(0).get("type").asText()).isEqualTo("input_text");
        assertThat(content.get(0).get("text").asText()).isEqualTo("what?");
        assertThat(content.get(1).get("type").asText()).isEqualTo("input_image");
        assertThat(content.get(1).get("image_url").asText()).isEqualTo("https://example.com/a.png");
    }

    @Test
    void encode_textOnly_stillUsesStringContent() throws Exception {
        UnifiedChatRequest ir = UnifiedChatRequest.builder()
                .model("m")
                .messages(List.of(UnifiedMessage.builder().role("user")
                        .contents(List.of(UnifiedContent.builder().type("text").text("hi").build())).build()))
                .build();
        JsonNode body = objectMapper.readTree(codec.encode(ir));
        assertThat(body.get("input").get(0).get("content").isTextual()).isTrue();
        assertThat(body.get("input").get(0).get("content").asText()).isEqualTo("hi");
    }
}
