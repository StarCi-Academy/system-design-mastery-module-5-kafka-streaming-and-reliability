# Build stage — compile and package the Spring Boot fat JAR.
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /app
# Copy pom.xml first for layer caching; dependencies download only when pom changes.
COPY pom.xml .
RUN mvn dependency:go-offline -q
# Copy source and build.
COPY src ./src
RUN mvn package -DskipTests -q

# Runtime stage — only the JRE and the fat JAR.
FROM eclipse-temurin:17-jre
WORKDIR /app
# Copy the packaged fat JAR from the build stage.
COPY --from=build /app/target/*.jar app.jar
# Expose the HTTP port (default 3000, overrideable via PORT env var).
EXPOSE 3000
ENTRYPOINT ["java", "-jar", "app.jar"]
