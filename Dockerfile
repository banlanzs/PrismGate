# syntax=docker/dockerfile:1.7
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app

COPY docker/maven-settings.xml /root/.m2/settings.xml

COPY pom.xml .

COPY src/main ./src/main
RUN --mount=type=cache,target=/root/.m2/repository \
    mvn -B -q package -Dmaven.test.skip=true
RUN java -Djarmode=tools -jar target/*.jar extract \
        --layers --launcher --destination /layers
RUN "$JAVA_HOME/bin/jlink" \
        --add-modules java.base,java.compiler,java.desktop,java.instrument,java.logging,java.management,java.naming,java.net.http,java.prefs,java.rmi,java.scripting,java.security.jgss,java.security.sasl,java.sql,java.sql.rowset,java.transaction.xa,java.xml,java.xml.crypto,jdk.crypto.ec,jdk.unsupported \
        --strip-debug \
        --no-man-pages \
        --no-header-files \
        --compress=2 \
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
