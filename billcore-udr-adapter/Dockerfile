# billcore-udr-adapter image. Build context is the repository root (the service builds against
# ums-core and ums-contracts from the same reactor):
#   docker build -f billcore-udr-adapter/Dockerfile -t billcore-udr-adapter .
# Run with KAFKA_BOOTSTRAP_SERVERS, BILLCORE_OUTPUT_DIR and BILLCORE_STATE_DIR (see docker-compose.yml).
ARG BUILD_IMAGE=maven:3.9-eclipse-temurin-21
ARG RUNTIME_IMAGE=eclipse-temurin:21-jre

FROM ${BUILD_IMAGE} AS build
ARG MAVEN_MIRROR=
RUN if [ -n "$MAVEN_MIRROR" ]; then mkdir -p /root/.m2 && printf '<settings><mirrors><mirror><id>m</id><mirrorOf>central</mirrorOf><url>%s</url></mirror></mirrors></settings>\n' "$MAVEN_MIRROR" > /root/.m2/settings.xml; fi
WORKDIR /src
COPY pom.xml .
COPY ums-core ./ums-core
COPY ums-contracts ./ums-contracts
COPY ums-archrules ./ums-archrules
COPY billcore-udr-adapter ./billcore-udr-adapter
# reactor members not built here
COPY decoder-svc/pom.xml ./decoder-svc/
COPY ums-mediation/pom.xml ./ums-mediation/
RUN mvn -B -q -pl billcore-udr-adapter -am package

FROM ${RUNTIME_IMAGE}
WORKDIR /opt/billcore-udr-adapter
COPY --from=build /src/billcore-udr-adapter/target/billcore-udr-adapter-5.2.1.jar lib/
RUN mkdir -p /var/ums/output/billing /var/ums/billcore-state
ENV BILLCORE_OUTPUT_DIR=/var/ums/output/billing \
    BILLCORE_STATE_DIR=/var/ums/billcore-state \
    LANG=C
ENTRYPOINT ["java", "-Dfile.encoding=ISO-8859-1", "-jar", "lib/billcore-udr-adapter-5.2.1.jar"]
