# dedup-aggregation-svc image. Build context is the repository root (the service builds against
# ums-core and ums-contracts from the same reactor):
#   docker build -f dedup-aggregation-svc/Dockerfile -t dedup-aggregation-svc .
# Run with KAFKA_BOOTSTRAP_SERVERS and a persistent volume at DEDUP_STATE_DIR (see docker-compose.yml).
ARG BUILD_IMAGE=maven:3.9-eclipse-temurin-21
ARG RUNTIME_IMAGE=eclipse-temurin:21-jre

FROM ${BUILD_IMAGE} AS build
# optional Maven Central mirror (e.g. when Central is rate limited): --build-arg MAVEN_MIRROR=https://...
ARG MAVEN_MIRROR=
RUN if [ -n "$MAVEN_MIRROR" ]; then mkdir -p /root/.m2 && printf '<settings><mirrors><mirror><id>m</id><mirrorOf>central</mirrorOf><url>%s</url></mirror></mirrors></settings>\n' "$MAVEN_MIRROR" > /root/.m2/settings.xml; fi
WORKDIR /src
COPY pom.xml .
COPY ums-core ./ums-core
COPY ums-contracts ./ums-contracts
COPY ums-archrules ./ums-archrules
COPY dedup-aggregation-svc ./dedup-aggregation-svc
# reactor members (not built here) + what the contract test reads
COPY decoder-svc/pom.xml ./decoder-svc/
COPY ums-mediation/pom.xml ./ums-mediation/
COPY ums-mediation/src/main/resources/ums.properties ./ums-mediation/src/main/resources/
COPY ums-mediation/golden-master/golden/input ./ums-mediation/golden-master/golden/input
RUN mvn -B -q -pl dedup-aggregation-svc -am package

FROM ${RUNTIME_IMAGE}
WORKDIR /opt/dedup-aggregation-svc
COPY --from=build /src/dedup-aggregation-svc/target/dedup-aggregation-svc-5.2.1.jar lib/
RUN mkdir -p /var/ums/dedup-state
ENV DEDUP_STATE_DIR=/var/ums/dedup-state \
    LANG=C
VOLUME /var/ums/dedup-state
ENTRYPOINT ["java", "-Dfile.encoding=ISO-8859-1", "-jar", "lib/dedup-aggregation-svc-5.2.1.jar"]
