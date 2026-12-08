# dedup-aggregation-svc

The UMS deduplicate + aggregate stages as a standalone Spring Boot 3 / Java 21 service: the
`DuplicateChecker` (UMS-301 two-phase `isDuplicate` / `markProcessed`) and `PartialCdrAggregator`
(RA-2024-031 `long` volumes) from `ums-core`, with their state in the versioned UMSSTATE files
`dedup.ser` / `pending.ser`. UMS runs it with `ums.dedup.mode=kafka`.

| Topic | Direction | Value (Avro, versioned) | What |
|---|---|---|---|
| `usage.normalized` | in | `NormalizedRecordEvent` (`usage.normalized/v1`) | one validated + normalised record of a file (`fileId`, `recordIndex`, `recordCount`) |
| `usage.deduped` | out | `DedupResultEvent` (`usage.deduped/v1`) | per record of a segment: `PASS` (record to enrich, an aggregated session for a final partial), `DUPLICATE` or `HELD` |
| `usage.dedup.marks` | in | `DedupMarkEvent` (`usage.dedup.marks/v1`) | the PASS records of a segment that survived enrichment: registered as processed |
| `usage.dedup.files` | out | `DedupFileEvent` (`usage.dedup.files/v1`) | progress of a file: `OPEN` segment n (+ `resultCount`), `COMMITTED` (state saved), `FAILED` (rolled back, `error`) |

Schemas and codecs live in `ums-contracts`; see [`ums-contracts/README.md`](../ums-contracts/README.md).

## Protocol (UMS-301)

UMS only registers a record after enrichment, so an R10/R20 reject is not a duplicate when ops
recycles it. Across a service boundary that is a conversation per file:

1. UMS sends the file's records to `usage.normalized` in one transaction.
2. The service runs them through the stage up to the first record whose key repeats one still
   waiting for enrichment in the same file (a *segment*; most files are one segment) and answers
   `OPEN` segment 0 with its results. Held partials are registered immediately, as in-process.
3. UMS enriches the PASS records and sends the survivors' `recordIndex`es as the segment's marks.
4. The service registers them and answers the next segment, or `COMMITTED` with, per mark,
   whether it was new (`marked`, the `markProcessed` result).

Within a file the outcome is exactly the in-process loop (`DedupAggregationStage` in `ums-core`,
compared against it in `DedupAggregationStageTest`).

## Delivery guarantees and state

* Key `<stream>/<file>` on every topic; one Kafka transaction per answer (file event, then its
  results), with the consumed offsets. Consumers use `isolation.level=read_committed`.
* Files run one at a time in the order they are complete, as the dedup keys and pending partials
  are shared by all streams: a file sees every file committed before it.
* Before `COMMITTED` is published the file's delta (added keys, changed sessions) is appended to
  `dedup-journal.ser`, then `dedup.ser` / `pending.ser` are saved. On startup committed journal
  entries are re-applied, so a crash between the files leaves no half state. Replayed records or
  marks of a journalled file are answered from the journal (last `dedup.journal-entries` files).
* No marks within `dedup.open-file-timeout`: the file is rolled back and `FAILED` (UMS moves it to
  `error/`). A file whose records never all arrive is dropped after the same timeout.
* Run a single instance: the state is global, not partitioned.

## Configuration

| Property | Env | Default |
|---|---|---|
| `dedup.state-dir` | `DEDUP_STATE_DIR` | `/var/ums/dedup-state` (`dedup.ser`, `pending.ser`, `dedup-journal.ser`) |
| `dedup.open-file-timeout` | | `30s` |
| `dedup.journal-entries` | | `64` |
| `dedup.poll-timeout` | | `200ms` |
| `dedup.topic-partitions` / `dedup.topic-replicas` | | `3` / `1` (topics are created at startup if missing) |
| `spring.kafka.bootstrap-servers` | `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |

Producer: idempotent, `acks=all`, transactional id prefix `dedup-aggregation-svc-${HOSTNAME}-`.
Existing UMS state can be moved over by copying `dedup.ser` / `pending.ser` (UMSSTATE v1, or the
legacy format, migrated on load) into `dedup.state-dir`.

## Build, test, run

```bash
mvn -pl dedup-aggregation-svc -am verify     # from the repository root
docker compose up -d --build kafka decoder-svc dedup-aggregation-svc
UMS_DEDUP_MODE=kafka docker compose run --rm ums
```

Tests:

* `DedupAggregationServiceContractTest` — the running service against embedded Kafka: the golden-master
  input (twice, with simulated R10/R20 rejects and a recycle, plus a file repeating its records)
  gives exactly the in-process outcome, the RA-2024-031 session, the same `dedup.ser` / `pending.ser`,
  keys and schema headers; unmarked files are rolled back; replayed marks are answered.
* `StageStateTest` — journal replay after a crash, rollback, ordering, journal trimming.
* `ArchitectureTest` — the shared `UmsServiceRules` (`ums-archrules`).
* `ums-core` `DedupAggregationStageTest`, `ums-contracts` `DedupWireContractTest` / `SchemaContractTest`.
* `ums-mediation` `KafkaDedupAggregationContractTest` — the consumer side of the same contract.
* End to end: `GM_DEDUP_MODE=kafka ums-mediation/golden-master/compare.sh --runner golden-master/runners/kafka-compose.sh`.
