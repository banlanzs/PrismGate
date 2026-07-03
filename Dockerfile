# ---------- 构建阶段（maven 镜像含 Maven + JDK21）----------
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app

# settings.xml：阿里云镜像 + 走宿主 Clash 代理（host.docker.internal:7890）
# 容器内 DNS 被 Clash fake-ip 劫持（解析到 127.x 虚假 IP），必须走代理才能访问公网 Maven 仓库
COPY docker/maven-settings.xml /root/.m2/settings.xml

# 先拷 pom 预下依赖，利用层缓存（依赖不变时跳过下载）
COPY pom.xml .
RUN mvn -B dependency:go-offline || true

COPY src ./src
RUN mvn -B -q package -DskipTests

# ---------- 运行阶段 ----------
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /app/target/*.jar app.jar

EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
