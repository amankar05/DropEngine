FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /workspace

COPY pom.xml .
COPY api/pom.xml api/pom.xml
COPY worker/pom.xml worker/pom.xml
COPY api/src api/src

RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -pl api -am package -DskipTests

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=build /workspace/api/target/dropengine-api-*.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
