# Build stage: compile with Maven (maven image includes mvn + JDK)
FROM maven:3.9-eclipse-temurin-21-alpine AS build
WORKDIR /app
COPY pom.xml .
# Pre-fetch dependencies for layer caching.
RUN --mount=type=cache,target=/root/.m2 \
    mvn -q dependency:go-offline -f pom.xml
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 \
    mvn -q package -DskipTests

# Run stage: slim JRE image
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=build /app/target/*.jar app.jar
EXPOSE 3000
ENTRYPOINT ["java", "-jar", "app.jar"]
