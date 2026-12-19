FROM maven:3.9.12-eclipse-temurin-21 AS build
WORKDIR /source
COPY proto/elog.proto proto/elog.proto
COPY workflow-service/pom.xml workflow-service/pom.xml
COPY workflow-service/src/main workflow-service/src/main
RUN mvn -B -ntp -f workflow-service/pom.xml -Dmaven.test.skip=true package

FROM eclipse-temurin:21.0.13.1_2-jre-noble
WORKDIR /app
COPY --from=build --chown=10001:10001 /source/workflow-service/target/workflow-service-0.1.0.jar /app/workflow.jar
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/workflow.jar"]
