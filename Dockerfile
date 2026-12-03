# One Dockerfile for every service: docker build --build-arg MODULE=gateway-service .
ARG REGISTRY=mirror.gcr.io/
FROM ${REGISTRY}library/maven:3.9-eclipse-temurin-21 AS build
ARG MODULE
WORKDIR /src
COPY pom.xml .
COPY common common
COPY gateway-service gateway-service
COPY processing-service processing-service
COPY notification-service notification-service
COPY merchant-mock merchant-mock
RUN --mount=type=cache,target=/root/.m2,sharing=locked \
    mvn -B -q -pl ${MODULE} -am package && cp ${MODULE}/target/app.jar /app.jar

FROM ${REGISTRY}library/eclipse-temurin:21-jre
RUN groupadd --system app && useradd --system --gid app app
WORKDIR /app
COPY --from=build /app.jar app.jar
USER app
ENV JAVA_OPTS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError"
EXPOSE 8080
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar"]
