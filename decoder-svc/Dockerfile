# decoder-svc image. Build context is the repository root (the service builds against ums-core and
# ums-contracts from the same reactor):
#   docker build -f decoder-svc/Dockerfile -t decoder-svc .
# Run with KAFKA_BOOTSTRAP_SERVERS and the collector's hand-off directory mounted at DECODER_INBOX
# (see docker-compose.yml).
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
COPY decoder-svc ./decoder-svc
# reactor members (not built here) + what the contract test reads from ums-mediation
COPY billcore-udr-adapter/pom.xml ./billcore-udr-adapter/
COPY ums-mediation/pom.xml ./ums-mediation/
COPY ums-mediation/src/main/resources/ums.properties ./ums-mediation/src/main/resources/
COPY ums-mediation/golden-master/golden/input ./ums-mediation/golden-master/golden/input
RUN mvn -B -q -pl decoder-svc -am package

FROM ${RUNTIME_IMAGE}
WORKDIR /opt/decoder-svc
COPY --from=build /src/decoder-svc/target/decoder-svc-5.2.1.jar lib/
RUN mkdir -p /var/ums/decoder-inbox
ENV DECODER_INBOX=/var/ums/decoder-inbox \
    LANG=C
ENTRYPOINT ["java", "-Dfile.encoding=ISO-8859-1", "-jar", "lib/decoder-svc-5.2.1.jar"]
