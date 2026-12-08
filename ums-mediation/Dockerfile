# Demo / dev only. Production runs as a plain JVM process on RHEL 6 (ossmed01).
# docker build -t ums .
# docker run --rm ums              -> generates sample CDRs and runs one mediation cycle
# docker run --rm -it ums bash     -> poke around /opt/ums/data afterwards
# SFTP collection: pass the MSC_ID_SFTP_* variables (see README), never bake them into the image.
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY src ./src
COPY refdata ./refdata
COPY golden-master/*.java ./golden-master/
RUN mvn -B -q package

FROM eclipse-temurin:21-jre
WORKDIR /opt/ums
COPY --from=build /src/target/ums-mediation-5.2.1.jar lib/
COPY refdata ./refdata
COPY bin ./bin
RUN chmod +x bin/ums.sh
CMD ["sh", "-c", "bin/ums.sh gen-samples && bin/ums.sh run-once && echo && echo '=== control totals' && cat data/audit/*.csv && echo '=== outputs' && find data/output -type f"]
