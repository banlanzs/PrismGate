package com.banlan.prismgate;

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
                .contains("ActiveProcessorCount=1")
                .contains("-T 1")
                .contains("--compress=1")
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
        String application = Files.readString(Path.of("src/main/resources/application.yml"));
        String webClientProvider = Files.readString(Path.of(
                "src/main/java/com/banlan/prismgate/infra/config/WebClientProvider.java"));

        assertThat(compose)
                .contains("-XX:MaxRAMPercentage=50.0")
                .contains("-XX:MaxDirectMemorySize=128m")
                .contains("-XX:MaxMetaspaceSize=160m")
                .contains("-Xss512k")
                .contains("MYBATIS_PLUS_CONFIGURATION_LOG_IMPL: org.apache.ibatis.logging.nologging.NoLoggingImpl")
                .contains("LOGGING_LEVEL_COM_BANLAN_PRISMGATE: info")
                .contains("SPRING_THYMELEAF_CACHE: \"true\"")
                .contains("/tmp:size=64m,mode=1777,exec");
        assertThat(application)
                .contains("maximum-pool-size: 10")
                .contains("minimum-idle: 2");
        assertThat(webClientProvider)
                .contains("ConnectionProvider.builder")
                .contains(".maxConnections(100)")
                .contains(".pendingAcquireMaxCount(200)")
                .contains(".maxIdleTime(Duration.ofSeconds(30))");
    }
}
