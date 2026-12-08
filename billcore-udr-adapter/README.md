# billcore-udr-adapter

The UMS BillCore UDR v2 distribution stage as a standalone Spring Boot 3 / Java 21 service. It
consumes postpaid usage records from Kafka, writes fixed-width ISO-8859-1 UDR v2 files using the
same `BillingUdrWriter` and `FileSequence` as UMS (`ums-core`), and publishes completion events:

| Topic | Direction | Value (Avro, versioned) | What |
|---|---|---|---|
| `usage.billing` | consume | `UsageBillingEvent` (`usage.billing/v1`) | one postpaid `UsageRecord` (`BillingRecordData`) with `recordIndex` / `fileRecordCount` |
| `usage.billing.files` | consume | `BillingFileEvent` (`usage.billing.files/v1`) | end of a file's postpaid records (`sourceStream`, `sourceFile`, `timezone`, `recordCount`) |
| `usage.billcore.files` | produce | `BillcoreFileEvent` (`usage.billcore.files/v1`) | UDR v2 file written (`WRITTEN`), empty file skipped (`EMPTY`), or write failure (`FAILED`), with allocated `fileSeq` and `outputFile` |

Schemas and codecs live in `ums-contracts`; see [`ums-contracts/README.md`](../ums-contracts/README.md).

## Delivery guarantees

* Key `<stream>/<file>`: every event of a file lands on the same partition of each topic.
* Consumes with `isolation.level=read_committed` and `enable.auto.commit=false`.
* Reassembles records per `handoffId` using `recordIndex` so output order always matches upstream
  order regardless of partition or poll ordering.
* Writes `UDR_<stream>_<ts>_<seq>.dat.tmp` in ISO-8859-1 (with header `H`, detail `D`, trailer `T`
  and checksum) and atomically renames to `.dat` (or deletes the `.tmp` file if 0 records).
* Per-stream sequence numbers are persisted in `<stateDir>/seq_<stream>.txt` (ISO-8859-1).
* Publishes `BillcoreFileEvent` and commits safe consumer offsets in a single Kafka transaction
  (`KafkaTemplate.executeInTransaction` + `sendOffsetsToTransaction`), never advancing a partition
  offset past an incomplete batch.

## Configuration

| Property | Env | Default |
|---|---|---|
| `billcore.output-dir` | `BILLCORE_OUTPUT_DIR` | `/var/ums/output/billing` |
| `billcore.state-dir` | `BILLCORE_STATE_DIR` | `/var/ums/billcore-state` |
| `billcore.consumer-group` | `BILLCORE_CONSUMER_GROUP` | `billcore-udr-adapter` |
| `billcore.poll-timeout-ms` | | `200` |
| `billcore.topic-partitions` / `billcore.topic-replicas` | | `3` / `1` (topics are created at startup if missing) |
| `spring.kafka.bootstrap-servers` | `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |

Producer: idempotent, `acks=all`, transactional id prefix `billcore-udr-adapter-${HOSTNAME}-`.

## Build, test, run

```bash
mvn -pl billcore-udr-adapter -am verify          # from the repository root
docker compose up -d --build kafka decoder-svc billcore-udr-adapter
docker compose run --rm ums                      # UMS cycle with decoder-svc + billcore-udr-adapter
```

Tests:

* `BillcoreAdapterContractTest` — the running adapter against embedded Kafka: multi-stream postpaid
  batches, out-of-order `recordIndex` reassembly, per-stream sequence numbering, empty files, exact
  UDR v2 file parity with `BillingUdrWriter`, and `usage.billcore.files` contract assertions.
* `ArchitectureTest` — the shared `UmsServiceRules` (`ums-archrules`).
* `ums-contracts` — schema fingerprints/compatibility and wire format.
* `ums-mediation` `KafkaBillingSinkContractTest` — the monolith producer/consumer side of the same contract.
* End to end: `ums-mediation/golden-master/compare.sh --runner golden-master/runners/kafka-compose.sh`.
