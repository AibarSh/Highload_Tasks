# Build:  docker build -t sis4/notification:1.0 .          (add --build-arg MVN_ARGS="-Pkafka -DskipTests" for the Kafka adapter)
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY src ./src
ARG MVN_ARGS="-Pkafka -DskipTests"
RUN mvn -q -B ${MVN_ARGS} package

FROM eclipse-temurin:21-jre
RUN useradd -r -u 10001 app
WORKDIR /app
COPY --from=build /src/target/sis4.jar /app/sis4.jar
USER 10001
EXPOSE 50051 9090
# MODE=api | worker selects the role; everything else is environment configuration (12-factor)
ENV MODE=api GRPC_PORT=50051 ADMIN_PORT=9090
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=70", "-XX:+UseG1GC", "-jar", "/app/sis4.jar"]
