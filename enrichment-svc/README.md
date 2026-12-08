# enrichment-svc

The UMS enrich stage as a standalone Spring Boot 3 / Java 21 service. It answers `usage.enrich`
batches with the same `RecordEnricher` as UMS (`ums-core`) and the same reference data
(`SubscriberCache`, `RatingZoneTable`, `RoamingPartnerTable`), and publishes:

| Topic | Value (Avro, versioned) | What |
|---|---|---|
| `usage.enrich` (in) | `EnrichRequestEvent` (`usage.enrich/v1`) | a batch of normalised `UsageRecord`s of one `<stream>/<file>`, with the stream timezone |
| `usage.enriched` | `EnrichedRecordEvent` (`usage.enriched/v1`) | one enriched record: the input record + account, rate plan, payment type, roaming, zone, tariff band |
| `usage.rejected` | `UsageRejectedEvent` (`usage.rejected/v1`) | `R10` (subscriber not found) / `R20` (no rating zone), original code and text, `handoffId` = batch id |
| `usage.enriched.batches` | `EnrichedBatchEvent` (`usage.enriched.batches/v1`) | end of a batch: `ENRICHED` with record/reject counts, or `FAILED` (unexpected error) with no records |

Schemas and codecs live in `ums-contracts`; see [`ums-contracts/README.md`](../ums-contracts/README.md).

## Delivery guarantees

* Replies keep the request key `<stream>/<file>`.
* Read-process-write, one Kafka transaction per request: records, rejects, the batch event last and
  the consumed `usage.enrich` offset. Consumers use `isolation.level=read_committed` and see a batch
  completely or not at all; a batch is answered once even across restarts.
* `recordIndex` / `batchRecordCount` give the request order across `usage.enriched` and
  `usage.rejected`.
* An unreadable request is logged and skipped (the requester times out); an unexpected error is a
  `FAILED` batch with the error text and no records.

## Configuration

| Property | Env | Default |
|---|---|---|
| `enrichment.ref.subscribers` / `rating-zones` / `roaming-partners` | `ENRICHMENT_REF_SUBSCRIBERS` / `_RATING_ZONES` / `_ROAMING_PARTNERS` | `./refdata/*.csv` (the image ships `ums-mediation/refdata`) |
| `enrichment.tariff.peak-start` / `peak-end` | `ENRICHMENT_PEAK_START` / `_END` | `8` / `20` (as `ums.tariff.*`) |
| `enrichment.topic-partitions` / `enrichment.topic-replicas` | | `3` / `1` (topics are created at startup if missing) |
| `spring.kafka.bootstrap-servers` | `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |

Reference data is loaded once at startup (as in UMS); restart to pick up new extracts.
Producer: idempotent, `acks=all`, transactional id prefix `enrichment-svc-${HOSTNAME}-`.

## Build, test, run

```bash
mvn -pl enrichment-svc -am verify                         # from the repository root
docker compose up -d --build kafka decoder-svc enrichment-svc
docker compose run --rm ums                               # UMS cycle, decode + enrich in the services
```

Tests:

* `EnrichmentServiceContractTest` — the running service against embedded Kafka: every golden-master
  input record is enriched (or R10 / R20 rejected) exactly as the in-process enricher does, keys,
  schema headers, counts, `FAILED` batches, unreadable requests.
* `ArchitectureTest` — the shared `UmsServiceRules` (`ums-archrules`).
* `ums-contracts` `EnrichmentContractTest` — schema fingerprints/compatibility, wire format.
* `ums-mediation` `KafkaRecordEnricherContractTest` — the consumer side of the same contract.
* End to end: `ums-mediation/golden-master/compare.sh --runner golden-master/runners/kafka-compose.sh`
  (decode and enrich in the services).
