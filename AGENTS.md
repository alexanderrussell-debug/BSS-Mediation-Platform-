# AGENTS.md

Guidance for agents working in this repository. Business context: `ums-mediation/README.md`.

## Layout

| Module | What | Rules |
|---|---|---|
| `ums-core` | Domain (`UsageRecord`, `StreamConfig`, `UmsConstants`, `DateUtil`) and the decoders | Plain Java + SLF4J. No Spring, Kafka, Avro. |
| `ums-contracts` | Topic names, versioned Avro schemas, `UmsWireCodec`, `UsageRecordMapper`, `DecoderHandoff` | No Spring, no Kafka client. Released schemas are frozen. |
| `ums-archrules` | `UmsServiceRules` — ArchUnit rules every service imports | |
| `ums-mediation` | The monolith (collect → … → distribute/audit/archive) and the golden master | Stage by stage, delegates to services behind a mode switch (`ums.decode.mode`). |
| `decoder-svc` | First extracted service (Spring Boot 3, Java 21) | Reference for new services. |
| `fraud-svc` | Fraud stage (`FraudRule`, FMS feed) over `usage.fraud.candidates` / `usage.fraud` / `usage.fraud.files` | `ums.fraud.mode`. |

Build everything from the root: `mvn clean install` (JDK 21, Maven 3.9). Encoding stays ISO-8859-1
everywhere — output files depend on it.

## Non-negotiables

* The golden master (`ums-mediation/golden-master/`) is the safety net. Outputs must stay
  field-identical to `golden/` except the intended differences listed in `golden-master/README.md`.
  Never recapture goldens to make a change pass.
* Every unbilled record is lost revenue: no change may drop, duplicate or reorder records
  silently. Rejects keep their reason codes (R00…R20) and texts.
* No secrets in code or config; use env vars (`${VAR:}`) or mounted files.
* New tests are JUnit 5.

## Extracting a stage into a service

Follow `.agents/skills/extract-ums-service/SKILL.md`. In short:

1. Module `<name>-svc/` (or `<name>-adapter/`) in the root reactor, package
   `com.meridiantel.bss.ums.svc.<name>`; Kafka code only in `…svc.<name>.kafka`.
2. Move the stage's logic into `ums-core` (framework-free) so the monolith and the service run the
   same code; do not copy it.
3. Topics and Avro schemas in `ums-contracts` (`schemas/<topic>/v1.avsc`, `SchemaVersions`,
   `UmsWireCodec`, pinned fingerprints in `SchemaContractTest`). Key `<stream>/<file>`, header
   `ums-schema`, one transaction per input file, `read_committed`, end-of-file event so consumers
   know a file is complete, and record order carried explicitly (`recordIndex`).
4. Tests the service must have and pass:
   * `ArchitectureTest` importing `UmsServiceRules` (`ArchTests.in(UmsServiceRules.class)`).
   * A producer contract test against embedded Kafka driven by the golden-master input
     (see `decoder-svc` `DecoderServiceContractTest`).
   * A consumer contract test in the module that consumes the topics (see `ums-mediation`
     `KafkaDecoderContractTest`).
   * The end-to-end golden master through the service:
     `golden-master/compare.sh --runner golden-master/runners/kafka-compose.sh`.
5. Add the service to `docker-compose.yml`, wire the monolith with a `ums.<stage>.mode` switch
   (default local = unchanged behaviour), and document topics/config in the service README.

## Verification commands

```bash
mvn clean install                                         # all modules, unit + contract + ArchUnit
docker build -f ums-mediation/golden-master/Dockerfile.golden -t ums-golden .
cd ums-mediation && golden-master/compare.sh --runner golden-master/runners/legacy-docker.sh  # in-process
cd ums-mediation && golden-master/compare.sh --runner golden-master/runners/kafka-compose.sh  # via services
```

When Docker Hub / Maven Central are rate limited use the mirrors listed in
`ums-mediation/golden-master/README.md` (`mirror.gcr.io/...`, `MAVEN_MIRROR`).
