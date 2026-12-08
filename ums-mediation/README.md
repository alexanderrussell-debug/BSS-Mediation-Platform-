# UMS — Usage Mediation System

**BSS usage mediation for Meridian Telecom Group (ASEAN)**

UMS collects raw usage records (CDRs) from the network — voice switches, the packet core and the SMSC —
decodes them, cleans them, removes duplicates, stitches partial data sessions together, enriches them with
customer and tariff information, and distributes them to billing, the data warehouse, the fraud system and
the prepaid OCS.

In production since 2011 (Singapore). Indonesia was added in 2016.

> **Status:** business-critical, maintenance only. Every unbilled record is lost revenue — changes need
> Revenue Assurance sign-off.

> This is a fictional company and a demonstration codebase. All numbers, IPs and credentials are fake.

---

## Tech stack

| Layer | Technology |
|---|---|
| Language | Java 21 |
| Framework | Spring Boot 3.5 — Java configuration (`config.UmsConfig`) |
| Scheduling | Spring `@Scheduled` (`config.MediationScheduler`) |
| Collection | Local directory pickup, SFTP (JSch), a Perl script for the SMSC |
| Decoding | Hand-written ASN.1 BER reader (MSC), CSV (PGW), pipe-delimited (SMSC) — in `ums-core`; in-process or in `decoder-svc` over Kafka (`ums.decode.mode`) |
| State | Versioned `UMSSTATE` files for duplicate keys and pending partial CDRs (`state.StateStore`) |
| Reference data | CSV extracts from BSS, loaded at startup |
| Logging | SLF4J + Logback (`logback-spring.xml`) |
| Tests | JUnit 5 |
| Build / run | Maven (legacy Ant `build.xml` still in the repo), Spring Boot executable JAR run by `bin/ums.sh` |

## How it works

```
 MSC (BER) ─┐                                                                   ┌─► BillCore UDR (postpaid)
 PGW (CSV) ─┼─► collect ─► decode ─► validate ─► normalise ─► dedup ─► aggregate ┤
 SMSC (|)  ─┘                                                  partials    │     ├─► OCS recon (prepaid)
                                                                            ▼     ├─► DWH feed (all)
                                                      enrich ─► filter ─► fraud ──┼─► FMS fraud feed
                                                                                  └─► reject files
                                         control totals per file ─► data/audit/
```

Every 15 minutes the Spring scheduler triggers a cycle (skipped if the previous one is still running); each stream runs in its own thread. See `docs/ARCHITECTURE.md`.

## Building

Requires **JDK 21** and Maven 3.9. UMS is part of the root Maven reactor (`ums-core`,
`ums-contracts`, `ums-archrules`, `ums-mediation`, `decoder-svc`); build from the repository root:

```bash
mvn clean install                                  # all modules and tests
mvn -pl ums-mediation -am package                  # UMS only
mvn -f ums-mediation test -Pregression-tests       # only the regression tests (after an install)
```

Produces the executable JAR `ums-mediation/target/ums-mediation-5.2.1.jar`. Source and output encoding stay
ISO-8859-1.

## Running locally

### Option A — Docker (easiest)

```bash
docker build -f ums-mediation/Dockerfile -t ums .     # from the repository root
docker run --rm ums
```

Generates a set of sample network files, runs one mediation cycle and prints the control totals and the
output files produced.

### Option B — Local JVM

```bash
mvn clean package
bin/ums.sh gen-samples     # writes sample CDRs into data/input/<STREAM>/
bin/ums.sh run-once        # one cycle, then exit
bin/ums.sh start           # daemon with the 15-minute schedule
bin/ums.sh status | stop
```

`bin/ums.sh` uses `$JAVA_HOME/bin/java` (Java 21+), or `java` on the `PATH`.

## Configuration

Property sources, lowest to highest precedence:

1. `ums.properties` in the JAR (`src/main/resources/ums.properties`)
2. `conf/ums.properties` in the working directory (`$UMS_HOME`, optional — the server override file)
3. environment variables, Spring Boot relaxed binding (`UMS_DATADIR`, `STREAM_MSC_ID_COLLECTOR`, ...)
4. JVM system properties (`-Dums.streams=PGW_SG`)
5. command-line arguments after the mode (`bin/ums.sh` passes none)

The schedule is `ums.schedule.cron`, Spring cron syntax (six fields, no `?`): `0 0/15 * * * *`.
`run-once` never starts the scheduler.

## Decode stage: in-process or decoder-svc

`ums.decode.mode=local` (default) decodes in-process, as before. With `ums.decode.mode=kafka`
(`UMS_DECODE_MODE=kafka`) each collected file is handed off to [`decoder-svc`](../decoder-svc/README.md)
through `ums.decode.inbox` (a directory shared with decoder-svc), and UMS reads the decoded records
back from `usage.raw` / `usage.rejected` / `usage.files` (`ums.decode.kafka.bootstrapServers`,
`KAFKA_BOOTSTRAP_SERVERS`). Records come back in decoder order and R00 rejects keep their text, so
validation and everything after it is unchanged. If decoder-svc reports the file `FAILED` or does
not answer within `ums.decode.timeout` (120s), the file goes to `error/` as an unreadable file would.

```bash
docker compose up -d --build kafka decoder-svc    # from the repository root
docker compose run --rm ums                       # gen-samples + run-once in kafka mode
```

## Enrich stage: in-process or enrichment-svc

`ums.enrich.mode=local` (default) enriches in-process, as before. With `ums.enrich.mode=kafka`
(`UMS_ENRICH_MODE=kafka`) each record that reaches enrichment is sent to
[`enrichment-svc`](../enrichment-svc/README.md) on `usage.enrich` and UMS waits for its reply on
`usage.enriched` / `usage.rejected` / `usage.enriched.batches` (`ums.enrich.kafka.bootstrapServers`,
`KAFKA_BOOTSTRAP_SERVERS`). R10 / R20 come back with their code and text and stay recyclable
(UMS-301), so dedup, filter, fraud and output are unchanged. If enrichment-svc reports the batch
`FAILED` or does not answer within `ums.enrich.timeout` (60s), the file goes to `error/`. The
reference data and `ums.tariff.*` used are enrichment-svc's.

```bash
docker compose up -d --build kafka decoder-svc enrichment-svc    # from the repository root
docker compose run --rm ums
```

## SFTP collection

`stream.<NAME>.collector=SFTP` pulls files from the network element over SFTP: list
`sftp.remoteDir`, download every regular file matching `filePattern` (as `NAME.part`, renamed when
complete), delete it on the remote side. `collector=FTP` was removed (SEC-2023-118); a stream still
configured with it fails with an explicit error. Credentials are never stored in `ums.properties` —
they come from the environment:

| Variable | Property | Notes |
|---|---|---|
| `MSC_ID_SFTP_HOST` | `stream.MSC_ID.sftp.host` | required for SFTP |
| `MSC_ID_SFTP_PORT` | `stream.MSC_ID.sftp.port` | default 22 |
| `MSC_ID_SFTP_USER` | `stream.MSC_ID.sftp.user` | required for SFTP |
| `MSC_ID_SFTP_PASSWORD` | `stream.MSC_ID.sftp.password` | or use one of the two below |
| `MSC_ID_SFTP_PASSWORD_FILE` | `stream.MSC_ID.sftp.passwordFile` | file whose first line is the password (K8s / Vault mounted secret) |
| `MSC_ID_SFTP_PRIVATE_KEY` | `stream.MSC_ID.sftp.privateKey` | path to a private key |
| `MSC_ID_SFTP_KNOWN_HOSTS` | `stream.MSC_ID.sftp.knownHosts` | default `conf/known_hosts`; unknown host keys are refused |
| `MSC_ID_SFTP_REMOTE_DIR` | `stream.MSC_ID.sftp.remoteDir` | default `/export/cdr/out` |
| `STREAM_MSC_ID_COLLECTOR` | `stream.MSC_ID.collector` | `SFTP` in production, `LOCAL` by default |

Other streams use the same keys (`stream.<NAME>.sftp.*`); `stream.<NAME>.sftp.strictHostKeyChecking=no`
exists for test rigs only.

The SMSC pull script `bin/legacy/smsc_pull.pl` (cron) reads `SMSC_SFTP_HOST`, `SMSC_SFTP_USER`,
`SMSC_SFTP_PASS` (optional with key authentication; password authentication needs `sshpass`),
`SMSC_SFTP_PORT`, `SMSC_REMOTE_DIR`, `SMSC_LOCAL_DIR` and `SMSC_PROTOCOL` (`sftp` by default; `ftp`
keeps the old active-mode FTP transfer for an SMSC that has not been moved to SFTP yet).

## State files and upgrading from 5.2

`data/state/dedup.ser` and `data/state/pending.ser` keep their names but use a versioned format
(`UMSSTATE` header, format version, state kind, payload, CRC32 — see `docs/ARCHITECTURE.md`). On the
first start after the upgrade, a file still in the old Java-serialization format is read once,
rewritten in the new format and the original is kept as `dedup.ser.legacy` / `pending.ser.legacy`.
Every dedup key and every pending partial survives; there is no need to drain partials before the
release. A state file that can't be read stops UMS with an error instead of starting empty. Delete
the `.legacy` files once the release is accepted.

### Where things land

| Path | What |
|---|---|
| `data/input/<STREAM>/` | Incoming network files |
| `data/output/billing/` | `UDR_*.dat` — BillCore fixed-width UDR v2 (postpaid) |
| `data/output/ocs/` | Prepaid usage for OCS reconciliation |
| `data/output/dwh/` | Data warehouse CSV (UTC) |
| `data/output/fraud/` | FMS feed |
| `data/output/reject/` | Rejected records with reason codes |
| `data/audit/` | Control totals per input file (Revenue Assurance) |
| `data/state/` | Duplicate keys, pending partial sessions, output file sequences |
| `data/archive/` | Processed input files (gzipped) |

## Streams

Configured in `src/main/resources/ums.properties` (overridden by `conf/ums.properties` on the server).

| Stream | Source | Format |
|---|---|---|
| `MSC_SG` | Singapore MSC | ASN.1 BER (3GPP 32.205 style) |
| `MSC_ID` | Indonesia MSCs (Jakarta, Makassar) | ASN.1 BER |
| `PGW_SG` | Singapore packet core | CSV, partial CDRs |
| `SMSC_SG` | Singapore SMSC | Pipe-delimited |

## Reference data

`refdata/` holds the nightly extracts: `subscribers.csv` (from BSS), `rating_zones.csv` (BSS Config team)
and `roaming_partners.csv` (Roaming team). They are loaded once at startup — the nightly cron restarts
UMS after the new extract lands (`bin/crontab.txt`).

## Reject reason codes

| Code | Meaning |
|---|---|
| R00 | Record could not be decoded |
| R01 | Served MSISDN missing / invalid |
| R02 | Start time missing, in the future, or older than 90 days |
| R03 / R04 | Negative duration / longer than 24h |
| R05 | Unknown record type |
| R10 | Subscriber not in reference data |
| R20 | No rating zone for destination |

## Documentation

* `docs/ARCHITECTURE.md` — processing chain, formats, state
* `docs/KNOWN_ISSUES.md` — open issues the team is aware of
* `golden-master/README.md` — golden-master output comparison and regression tests
* `CHANGELOG.txt` — release history

## Contacts

BSS Engineering (Mediation) — `bss-mediation@meridiantel.example` · Revenue Assurance — `ra@meridiantel.example`
