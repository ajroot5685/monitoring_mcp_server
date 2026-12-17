FROM eclipse-temurin:25-jdk-noble AS builder
WORKDIR /workspace

COPY gradlew settings.gradle build.gradle ./
COPY gradle ./gradle
RUN chmod +x gradlew && ./gradlew dependencies --no-daemon

COPY src ./src
RUN ./gradlew bootJar --no-daemon -x test

FROM eclipse-temurin:25-jre-noble
WORKDIR /app

RUN useradd --system --uid 1001 --create-home appuser
COPY --from=builder /workspace/build/libs/*.jar /app/app.jar
RUN chown -R appuser:appuser /app

USER appuser
EXPOSE 8080

ENTRYPOINT ["java", "--enable-native-access=ALL-UNNAMED","-XX:+UseContainerSupport", "-XX:MaxRAMPercentage=65.0", "-jar", "/app/app.jar"]