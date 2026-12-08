# Demo / dev only. Production runs as a plain JVM process on RHEL 6 (ossmed01).
# Build context is the repository root (ums-mediation builds against ums-core / ums-contracts):
# docker build -f ums-mediation/Dockerfile -t ums .
# docker run --rm ums              -> generates sample CDRs and runs one mediation cycle
# docker run --rm -it ums bash     -> poke around /opt/ums/data afterwards
# SFTP collection: pass the MSC_ID_SFTP_* variables (see README), never bake them into the image.
# decoder-svc: UMS_DECODE_MODE=kafka (see ../docker-compose.yml).
ARG BUILD_IMAGE=maven:3.9-eclipse-temurin-21
ARG RUNTIME_IMAGE=eclipse-temurin:21-jre

FROM ${BUILD_IMAGE} AS build
ARG MAVEN_MIRROR=
RUN if [ -n "$MAVEN_MIRROR" ]; then mkdir -p /root/.m2 && printf '<settings><mirrors><mirror><id>m</id><mirrorOf>central</mirrorOf><url>%s</url></mirror></mirrors></settings>\n' "$MAVEN_MIRROR" > /root/.m2/settings.xml; fi
WORKDIR /src
COPY pom.xml .
COPY ums-core ./ums-core
COPY ums-contracts ./ums-contracts
COPY ums-archrules/pom.xml ./ums-archrules/
COPY decoder-svc/pom.xml ./decoder-svc/
COPY dedup-aggregation-svc/pom.xml ./dedup-aggregation-svc/
COPY ums-mediation/pom.xml ./ums-mediation/
COPY ums-mediation/src ./ums-mediation/src
COPY ums-mediation/refdata ./ums-mediation/refdata
COPY ums-mediation/golden-master/*.java ./ums-mediation/golden-master/
COPY ums-mediation/golden-master/golden/input ./ums-mediation/golden-master/golden/input
RUN mvn -B -q -pl ums-mediation -am package

FROM ${RUNTIME_IMAGE}
WORKDIR /opt/ums
COPY --from=build /src/ums-mediation/target/ums-mediation-5.2.1.jar lib/
COPY ums-mediation/refdata ./refdata
COPY ums-mediation/bin ./bin
RUN chmod +x bin/ums.sh
CMD ["sh", "-c", "bin/ums.sh gen-samples && bin/ums.sh run-once && echo && echo '=== control totals' && cat data/audit/*.csv && echo '=== outputs' && find data/output -type f"]
