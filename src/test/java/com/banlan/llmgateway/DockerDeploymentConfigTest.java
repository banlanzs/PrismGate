package com.banlan.llmgateway;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class DockerDeploymentConfigTest {

    @Test
    void dockerBuildKeepsContextAndRuntimeImageSmall() throws IOException {
        String dockerignore = Files.readString(Path.of(".dockerignore"));
        String dockerfile = Files.readString(Path.of("Dockerfile"));

        assertThat(dockerignore).contains(".git", "target", "reference", "Java-learning");
        assertThat(dockerfile)
                .contains("jlink")
                .contains("jarmode=tools")
                .contains("COPY src/main ./src/main")
                .contains("org.springframework.boot.loader.launch.JarLauncher")
                .contains("USER 10001:10001")
                .doesNotContain("dependency:go-offline");
    }

    @Test
    void composeBoundsRuntimeResourcesAndStorageGrowth() throws IOException {
        String compose = Files.readString(Path.of("docker-compose.yml"));

        assertThat(compose)
                .contains("max-size: \"10m\"")
                .contains("restart: unless-stopped")
                .contains("mem_limit: 768m")
                .contains("cpus: 2.0")
                .contains("--innodb-redo-log-capacity=64M")
                .contains("--binlog-expire-logs-seconds=604800")
                .contains("--maxmemory 64mb")
                .contains("--maxmemory-policy volatile-lru")
                .contains("type: tmpfs")
                .contains("target: /data")
                .contains("size: 16777216");
    }

    @Test
    void gatewayContainerUsesProductionRuntimeDefaults() throws IOException {
        String compose = Files.readString(Path.of("docker-compose.yml"));

        assertThat(compose)
                .contains("-XX:MaxRAMPercentage=60.0")
                .contains("MYBATIS_PLUS_CONFIGURATION_LOG_IMPL: org.apache.ibatis.logging.nologging.NoLoggingImpl")
                .contains("LOGGING_LEVEL_COM_BANLAN_LLMGATEWAY: info")
                .contains("SPRING_THYMELEAF_CACHE: \"true\"")
                .contains("/tmp:size=64m,mode=1777,exec");
    }
}
