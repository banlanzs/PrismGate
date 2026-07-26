# syntax=docker/dockerfile:1.7
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app

# 1 核/小主机：限制构建期 JVM 可见 CPU，避免 mvn/javac/jlink 把宿主打满
ENV MAVEN_OPTS="-XX:ActiveProcessorCount=1 -Xmx1024m" \
    JAVA_TOOL_OPTIONS="-XX:ActiveProcessorCount=1"

# 默认用仓库里的通用 settings（直连 Maven Central，无代理无镜像）。
# 本地需要走 Clash / 阿里云镜像时，由 docker-compose.override.yml 把这个 ARG
# 指向 docker/maven-settings.local.xml（该文件不入库）。
ARG MAVEN_SETTINGS=docker/maven-settings.xml
COPY ${MAVEN_SETTINGS} /root/.m2/settings.xml

COPY pom.xml .

COPY src/main ./src/main
# -T 1：单线程 reactor；不并行模块编译，拉长总时间但压峰值 CPU
RUN --mount=type=cache,target=/root/.m2/repository \
    mvn -B -q -T 1 package -Dmaven.test.skip=true
RUN java -Djarmode=tools -jar target/*.jar extract \
        --layers --launcher --destination /layers
# compress=1 比 2 省大量 CPU；镜像略大可接受
RUN "$JAVA_HOME/bin/jlink" \
        --add-modules java.base,java.compiler,java.desktop,java.instrument,java.logging,java.management,java.naming,java.net.http,java.prefs,java.rmi,java.scripting,java.security.jgss,java.security.sasl,java.sql,java.sql.rowset,java.transaction.xa,java.xml,java.xml.crypto,jdk.crypto.ec,jdk.jfr,jdk.management,jdk.unsupported \
        --strip-debug \
        --no-man-pages \
        --no-header-files \
        --compress=1 \
        --output /opt/jre

FROM debian:bookworm-slim
ENV JAVA_HOME=/opt/java \
    PATH="/opt/java/bin:${PATH}"
WORKDIR /app
COPY --from=build /opt/jre /opt/java
COPY --from=build /layers/dependencies/ ./
COPY --from=build /layers/snapshot-dependencies/ ./
COPY --from=build /layers/spring-boot-loader/ ./
COPY --from=build /layers/application/ ./

EXPOSE 8080
USER 10001:10001
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
