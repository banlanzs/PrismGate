package com.banlan.prismgate.ingress.openai;

import com.banlan.prismgate.core.service.ImageService;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OpenAIImagesControllerTest {

    @Test
    void generate_delegatesToImageService() {
        ImageService imageService = mock(ImageService.class);
        when(imageService.generate(anyString(), isNull(), any(), any(), any()))
                .thenReturn(Mono.just("{\"created\":1,\"data\":[{\"url\":\"http://example/img\"}]}"));

        WebTestClient.bindToController(new OpenAIImagesController(imageService)).build()
                .post().uri("/v1/images/generations")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"grok-imagine-image\",\"prompt\":\"a chair\",\"n\":1,\"response_format\":\"url\"}")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_JSON)
                .expectBody(String.class).isEqualTo("{\"created\":1,\"data\":[{\"url\":\"http://example/img\"}]}");

        verify(imageService).generate(anyString(), isNull(), any(), any(), any());
    }
}
