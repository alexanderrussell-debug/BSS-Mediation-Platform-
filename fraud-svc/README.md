# fraud-svc

The UMS fraud stage as a standalone Spring Boot 3 / Java 21 service. It screens the enriched records
UMS is about to distribute with the same `FraudRule` as UMS (`ums-core`) and answers with one verdict
per record; for a suspicious record the verdict carries the FMS feed line (`FmsFeedRecord`).

| Topic | Value (Avro, versioned) | What |
|---|---|---|
| `usage.fraud.candidates` | `FraudCandidateEvent` (`usage.fraud.candidates/v1`) | one enriched record of a file (UMS → fraud-svc) |
| `usage.fraud` | `FraudVerdictEvent` (`usage.fraud/v1`) | its verdict: `suspicious` + `fmsRecord` (fraud-svc → UMS) |
| `usage.fraud.files` | `FraudFileEvent` (`usage.fraud.files/v1`) | end of a file's screening: `SCREENED` or `FAILED` + `error` (fraud-svc → UMS) |

Schemas and codecs live in `ums-contracts`; see [`ums-contracts/README.md`](../ums-contracts/README.md).

## Delivery guarantees

* Key `<stream>/<file>` on all three topics; UMS also sends the `screeningId` in the
  `ums-screening-id` header of each candidate.
* UMS writes all candidates of a file in one Kafka transaction; fraud-svc consumes with
  `isolation.level=read_committed` and writes the verdicts of each polled batch in a transaction
  bound to the consumed offsets (Spring Kafka transactional listener).
* `screeningId` / `recordIndex` / `fileRecordCount` identify a verdict; UMS writes the FMS lines in
  `recordIndex` order, so the FMS feed is the in-process one.
* After the verdict on a file's last candidate, `SCREENED` is published on `usage.fraud.files` in
  the same transaction.
* A candidate that cannot be decoded fails its file: `FAILED` (with the decode error) is published
  on `usage.fraud.files` in the same transaction, for the screening named by its
  `ums-screening-id` header, and the screening's remaining candidates are skipped. UMS moves the
  file to `error/` at once, as with decoder-svc's `DecodedFileEvent` `FAILED`. A candidate without
  that header cannot be attributed to a file and is only logged; UMS then times out the file
  (`ums.fraud.timeout`).

## Configuration

| Property | Env | Default |
|---|---|---|
| `fraud.long-call-sec` | | `600` (INTL_ROW / INTL_SATELLITE / SG_PREMIUM) |
| `fraud.roaming-call-sec` | | `3600` |
| `fraud.roaming-data-bytes` | | `524288000` (500 MB) |
| `fraud.topic-partitions` / `fraud.topic-replicas` | | `3` / `1` (topics are created at startup if missing) |
| `spring.kafka.bootstrap-servers` | `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |

## Build and run

```bash
mvn -pl fraud-svc -am install                 # from the repository root
docker compose up -d --build kafka fraud-svc
```
