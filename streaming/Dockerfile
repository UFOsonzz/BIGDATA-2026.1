# The jar is platform independent, so Maven always runs natively on the build host.
FROM --platform=$BUILDPLATFORM maven:3.9.9-eclipse-temurin-17@sha256:f58d59b6273e785ac0a4477f6e9b5ba1d7731c75b906c0f7b34076f1851318cc AS build
WORKDIR /build
COPY pom.xml ./
RUN --mount=type=cache,target=/root/.m2 mvn -q dependency:go-offline
COPY src ./src
ARG SKIP_TESTS=true
RUN --mount=type=cache,target=/root/.m2 mvn -q package -DskipTests=${SKIP_TESTS}
FROM flink:1.20.3-scala_2.12-java17@sha256:6a2b771c073b523e43d72b46e338ce6cef25e969965444f6afe1b0bb15fa9772
RUN mkdir -p /opt/flink/plugins/s3-fs-hadoop && cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/
COPY --from=build /build/target/finstream-job-0.1.0.jar /opt/flink/usrlib/finstream.jar
