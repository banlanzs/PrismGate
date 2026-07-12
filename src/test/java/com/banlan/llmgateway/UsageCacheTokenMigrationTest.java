package com.banlan.llmgateway;

import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class UsageCacheTokenMigrationTest {

    @Test
    void usageLogStoresReadAndWriteCacheTokens() throws Exception {
        String sql = Files.readString(Path.of(
                "src/main/resources/db/migration/V9__usage_log_cache_tokens.sql"));

        assertThat(sql)
                .contains("cache_read_tokens")
                .contains("cache_write_tokens");
    }
}
