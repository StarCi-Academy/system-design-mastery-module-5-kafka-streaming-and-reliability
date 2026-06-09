# Stage 1: build with Maven.
FROM maven:3.9-eclipse-temurin-21 AS builder

WORKDIR /app

# Cache dependency downloads separately from source compilation.
COPY pom.xml .
RUN mvn dependency:go-offline -q

# Copy source and build the fat JAR.
COPY src ./src
RUN mvn package -DskipTests -q

# Stage 2: minimal JRE runtime.
FROM eclipse-temurin:21-jre-alpine

WORKDIR /app

COPY --from=builder /app/target/*.jar app.jar

# Run as non-root for security.
RUN adduser -D appuser
USER appuser

EXPOSE 3000

ENTRYPOINT ["java", "-jar", "app.jar"]
