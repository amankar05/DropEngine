FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /workspace

COPY pom.xml .
COPY api/pom.xml api/pom.xml
COPY worker/pom.xml worker/pom.xml
COPY worker/src worker/src

RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -pl worker -am package -DskipTests

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=build /workspace/worker/target/dropengine-worker-*.jar app.jar
EXPOSE 8081
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
