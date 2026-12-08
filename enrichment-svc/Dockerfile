# enrichment-svc image. Build context is the repository root (the service builds against ums-core and
# ums-contracts from the same reactor):
#   docker build -f enrichment-svc/Dockerfile -t enrichment-svc .
# Run with KAFKA_BOOTSTRAP_SERVERS; the reference data defaults to the ums-mediation/refdata copy in the
# image (mount the nightly extracts and set ENRICHMENT_REF_* in production, see README).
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
COPY enrichment-svc ./enrichment-svc
# reactor member (not built here) + what the contract test reads from it
COPY ums-mediation/pom.xml ./ums-mediation/
COPY decoder-svc/pom.xml ./decoder-svc/
COPY ums-mediation/src/main/resources/ums.properties ./ums-mediation/src/main/resources/
COPY ums-mediation/golden-master/golden/input ./ums-mediation/golden-master/golden/input
COPY ums-mediation/refdata ./ums-mediation/refdata
RUN mvn -B -q -pl enrichment-svc -am package

FROM ${RUNTIME_IMAGE}
WORKDIR /opt/enrichment-svc
COPY --from=build /src/enrichment-svc/target/enrichment-svc-5.2.1.jar lib/
COPY ums-mediation/refdata ./refdata
ENV LANG=C
ENTRYPOINT ["java", "-Dfile.encoding=ISO-8859-1", "-jar", "lib/enrichment-svc-5.2.1.jar"]
