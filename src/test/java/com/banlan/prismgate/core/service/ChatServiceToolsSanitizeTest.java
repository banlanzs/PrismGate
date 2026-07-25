package com.banlan.prismgate.core.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.Method;

import static org.assertj.core.api.Assertions.assertThat;

/** 透传 tools 清洗：缺 parameters 补空 schema，name 为空丢弃。 */
class ChatServiceToolsSanitizeTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void sanitizeToolsInBody_fillsMissingParametersAndDropsBlankNames() throws Exception {
        ObjectNode body = objectMapper.readValue("""
                {
                  "model": "m",
                  "messages": [],
                  "tools": [
                    {"type":"function","function":{"name":"ok","parameters":{"type":"object"}}},
                    {"type":"function","function":{"name":"ns_tool","description":"no schema"}},
                    {"type":"function","function":{"name":null}},
                    {"type":"function","function":{"name":"","description":"blank"}}
                  ]
                }
                """, ObjectNode.class);

        invokeSanitize(body);

        JsonNode tools = body.get("tools");
        assertThat(tools).hasSize(2);
        assertThat(tools.get(0).path("function").path("name").asText()).isEqualTo("ok");
        assertThat(tools.get(1).path("function").path("name").asText()).isEqualTo("ns_tool");
        assertThat(tools.get(1).path("function").path("parameters").path("type").asText()).isEqualTo("object");
        assertThat(tools.get(1).path("function").path("parameters").path("properties").isObject()).isTrue();
    }

    @Test
    void sanitizeToolsInBody_responsesFlatTools() throws Exception {
        ObjectNode body = objectMapper.readValue("""
                {
                  "model": "m",
                  "input": [],
                  "tools": [
                    {"type":"function","name":"shell","parameters":{"type":"object"}},
                    {"type":"function","name":"ns"}
                  ]
                }
                """, ObjectNode.class);

        invokeSanitize(body);

        assertThat(body.get("tools")).hasSize(2);
        assertThat(body.get("tools").get(1).path("parameters").path("type").asText()).isEqualTo("object");
    }

    private void invokeSanitize(ObjectNode body) throws Exception {
        Method m = ChatService.class.getDeclaredMethod("sanitizeToolsInBody", ObjectNode.class);
        m.setAccessible(true);
        ChatService real = Mockito.mock(ChatService.class, Mockito.CALLS_REAL_METHODS);
        Field f = ChatService.class.getDeclaredField("objectMapper");
        f.setAccessible(true);
        f.set(real, objectMapper);
        m.invoke(real, body);
    }
}
