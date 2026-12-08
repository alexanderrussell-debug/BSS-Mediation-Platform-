---
name: extract-ums-service
description: Extract one stage of the UMS mediation chain (ums-mediation) into a standalone Spring Boot 3 / Java 21 service that talks over Kafka with versioned Avro contracts, keeping the golden master green. Use for decoder-svc, dedup-aggregation-svc, enrichment-svc, fraud-svc, billcore-udr-adapter and similar.
---

# Extract a UMS service

Reference implementation: `decoder-svc` (+ `ums-contracts`, `ums-archrules`, `ums-mediation`
`decodesvc` package). Read `AGENTS.md` first. Base new work on the branch that contains decoder-svc.

## 1. Scope the stage

* Find the stage in `ums-mediation/.../engine/StreamProcessor.java` and list its inputs, outputs,
  state (`data/state/*`), reference data and reject codes. Write this down in the PR.
* Decide the topics it consumes/produces. Existing: `usage.raw`, `usage.rejected`, `usage.files`
  (decoder-svc). Name new ones `usage.<stage>` (e.g. `usage.deduped`, `usage.enriched`,
  `usage.rated`) and keep rejects on `usage.rejected` with the original reason code and text.

## 2. Shared code

* Move the stage logic into `ums-core` (framework-free, SLF4J only) so the monolith and the
  service execute identical code. Keep class names and behaviour; no rewrites.
* State that must survive restarts stays in the versioned `UMSSTATE` format (`state.StateStore`);
  do not introduce Java serialization.

## 3. Contracts (`ums-contracts`)

* Avro schema in `src/main/avro`, frozen copy `src/main/resources/schemas/<topic>/v1.avsc`,
  version in `SchemaVersions`, codec in `UmsWireCodec`, fingerprint pinned in `SchemaContractTest`,
  wire fixture + round trip in `WireContractTest`.
* Event shape: `handoffId` (or upstream file id), `recordIndex`, `fileRecordCount`, the payload,
  and an end-of-file event with counts/status. Key `<stream>/<file>`, header `ums-schema`.
* Released schemas are never edited; evolve with `v<N+1>` and compatible changes only.

## 4. The service module

* `<name>/pom.xml` (copy `decoder-svc/pom.xml`), add to the root `<modules>`.
* Package `com.meridiantel.bss.ums.svc.<name>`; Kafka/Avro code only in `..svc.<name>.kafka..`.
* Constructor injection, `@ConfigurationProperties`, SLF4J, no `System.out`.
* Consume with `isolation.level=read_committed`; produce transactionally, one transaction per
  input file (`KafkaTemplate.executeInTransaction`), commit consumed offsets in that transaction
  (read-process-write) so a file is processed exactly once.
* Preserve record order using `recordIndex`; never reorder or drop.
* `Dockerfile` (root build context, like `decoder-svc/Dockerfile`) and a service in
  `docker-compose.yml`.

## 5. Monolith wiring

* Add `ums.<stage>.mode=local|kafka` to `ums-mediation` (`UmsProperties`, `UmsConfig`, `ums.properties`).
  `local` is the default and must be byte-for-byte the old behaviour.
* `kafka` delegates the stage to the service and reads its output back, like `KafkaDecoder`.
* Extend `golden-master/runners/kafka-compose.sh` env (`UMS_<STAGE>_MODE=kafka`) and the compose
  stack so the end-to-end run goes through the new service.

## 6. Required tests (all must pass before the PR)

```bash
mvn clean install                                   # unit, contract, ArchUnit, all modules
docker build -f ums-mediation/golden-master/Dockerfile.golden -t ums-golden .
cd ums-mediation
golden-master/compare.sh --runner golden-master/runners/legacy-docker.sh   # local mode
golden-master/compare.sh --runner golden-master/runners/kafka-compose.sh   # through the services
GM_MODE=concurrent golden-master/compare.sh --runner golden-master/runners/kafka-compose.sh
```

* `ArchitectureTest`: `@ArchTest static final ArchTests ums = ArchTests.in(UmsServiceRules.class);`
  with `@AnalyzeClasses(packages = "com.meridiantel.bss.ums", importOptions = DoNotIncludeTests)`.
* Producer contract test against `@EmbeddedKafka`, fed from `golden-master/golden/input`, asserting
  the published events equal what the in-process stage produces (see `DecoderServiceContractTest`).
* Consumer contract test where the topic is consumed (see `KafkaDecoderContractTest`).
* Golden master: only the intended differences from `golden-master/README.md` (RA-2024-031
  charging id 10002). Any other diff is a bug in the extraction; never recapture goldens.

Mirrors when Docker Hub / Maven Central are rate limited: `KAFKA_IMAGE=mirror.gcr.io/apache/kafka:3.9.1`,
`BUILD_IMAGE=mirror.gcr.io/library/maven:3.9-eclipse-temurin-21`,
`RUNTIME_IMAGE=mirror.gcr.io/library/eclipse-temurin:21-jre`,
`MAVEN_MIRROR=https://maven-central.storage-download.googleapis.com/maven2/` (Dockerfile build arg;
`GM_*` equivalents for `capture.sh`).

## 7. PR

New branch, new PR, stacked on the decoder-svc PR until it merges. Description: stage scope,
topics + schema versions, delivery guarantees, test output (ArchUnit, contract, both golden runs),
and anything not tested.
