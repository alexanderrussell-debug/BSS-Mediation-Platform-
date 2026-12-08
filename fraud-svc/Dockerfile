# fraud-svc image. Build context is the repository root (the service builds against ums-core and
# ums-contracts from the same reactor):
#   docker build -f fraud-svc/Dockerfile -t fraud-svc .
# Run with KAFKA_BOOTSTRAP_SERVERS (see docker-compose.yml).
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
COPY decoder-svc/pom.xml ./decoder-svc/
COPY fraud-svc ./fraud-svc
# reactor member (not built here) + what the contract test reads from it
COPY ums-mediation/pom.xml ./ums-mediation/
COPY ums-mediation/golden-master/golden/output/dwh ./ums-mediation/golden-master/golden/output/dwh
COPY ums-mediation/golden-master/golden/output/fraud ./ums-mediation/golden-master/golden/output/fraud
RUN mvn -B -q -pl fraud-svc -am package

FROM ${RUNTIME_IMAGE}
WORKDIR /opt/fraud-svc
COPY --from=build /src/fraud-svc/target/fraud-svc-5.2.1.jar lib/
ENV LANG=C
ENTRYPOINT ["java", "-Dfile.encoding=ISO-8859-1", "-jar", "lib/fraud-svc-5.2.1.jar"]
