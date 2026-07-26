package com.banlan.prismgate.core.service;

import com.banlan.prismgate.gateway.exception.GatewayException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ImageServiceRequestTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void parse_requiresModelAndPrompt() {
        assertThatThrownBy(() -> ImageService.ImageRequest.parse(mapper, "{\"prompt\":\"x\"}"))
                .isInstanceOf(GatewayException.class)
                .hasMessageContaining("model");
        assertThatThrownBy(() -> ImageService.ImageRequest.parse(mapper, "{\"model\":\"m\"}"))
                .isInstanceOf(GatewayException.class)
                .hasMessageContaining("prompt");
    }

    @Test
    void toUpstreamJson_replacesModelAndKeepsOptionalFields() throws Exception {
        ImageService.ImageRequest req = ImageService.ImageRequest.parse(mapper, """
                {
                  "model": "gateway-img",
                  "prompt": "a red chair",
                  "n": 2,
                  "response_format": "url",
                  "aspect_ratio": "16:9",
                  "channelId": 99
                }
                """);
        String json = req.toUpstreamJson(mapper, "upstream-img");
        JsonNode body = mapper.readTree(json);
        assertThat(body.path("model").asText()).isEqualTo("upstream-img");
        assertThat(body.path("prompt").asText()).isEqualTo("a red chair");
        assertThat(body.path("n").asInt()).isEqualTo(2);
        assertThat(body.path("response_format").asText()).isEqualTo("url");
        assertThat(body.path("aspect_ratio").asText()).isEqualTo("16:9");
        assertThat(body.has("channelId")).isFalse();
    }

    @Test
    void fromParts_defaultsResponseFormatUrl() throws Exception {
        ImageService.ImageRequest req = ImageService.ImageRequest.fromParts(
                mapper, "m", "p", null, null, null, null, null);
        JsonNode body = mapper.readTree(req.toUpstreamJson(mapper, "u"));
        assertThat(body.path("n").asInt()).isEqualTo(1);
        assertThat(body.path("response_format").asText()).isEqualTo("url");
        assertThat(body.has("size")).isFalse();
    }
}
