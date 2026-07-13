package com.banlan.llmgateway.admin;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class DatasourceEncodingConfigTest {

    @Test
    void datasourceForcesUtf8mb4SessionOnNewConnections() throws Exception {
        String yaml = readApplicationYaml();

        assertThat(yaml).contains("connection-init-sql: SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci");
    }

    private String readApplicationYaml() throws Exception {
        try (var stream = getClass().getResourceAsStream("/application.yml")) {
            assertThat(stream).isNotNull();
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
