# decoder-svc

The UMS decode stage as a standalone Spring Boot 3 / Java 21 service. It takes raw network files
handed off by the collector, decodes them with the same decoders as UMS (`ums-core`), and publishes:

| Topic | Value (Avro, versioned) | What |
|---|---|---|
| `usage.raw` | `UsageRawEvent` (`usage.raw/v1`) | one decoded `UsageRecord` |
| `usage.rejected` | `UsageRejectedEvent` (`usage.rejected/v1`) | a record the decoder could not decode, `reasonCode=R00`, `reason="Decode error: ..."` |
| `usage.files` | `DecodedFileEvent` (`usage.files/v1`) | end of a file: `DECODED` with record/reject counts, or `FAILED` (unreadable file, unknown type) with no records |

Schemas, codecs and the hand-off format live in `ums-contracts`; see
[`ums-contracts/README.md`](../ums-contracts/README.md).

## Delivery guarantees

* Key `<stream>/<file>`: every event of a file lands on the same partition of each topic.
* One Kafka transaction per file (raw + rejected + the `usage.files` event last). Consumers use
  `isolation.level=read_committed` and see a file completely or not at all.
* `recordIndex` / `fileRecordCount` give the decoder order across `usage.raw` and `usage.rejected`;
  downstream stages rely on it (dedup keeps the first occurrence, partials aggregate in order).
* The hand-off is deleted only after the transaction commits. If publishing fails, the hand-off stays
  in the inbox and is retried on the next poll (at-least-once per file; `handoffId` lets consumers
  drop a replayed file).
* A hand-off that cannot be read (bad descriptor, unknown version) is moved aside to
  `.invalid-<id>` and logged; it never blocks the inbox.

## Collector hand-off

The collector (UMS with `ums.decode.mode=kafka`) writes `<inbox>/.<id>.tmp/{handoff.properties,<file>}`
and renames it to `<inbox>/<id>/` (`DecoderHandoff.write`). decoder-svc polls `decoder.inbox`
every `decoder.poll-interval-ms`. In compose the inbox is the shared `decoder-inbox` volume.

## Configuration

| Property | Env | Default |
|---|---|---|
| `decoder.inbox` | `DECODER_INBOX` | `/var/ums/decoder-inbox` |
| `decoder.poll-interval-ms` | | `500` |
| `decoder.topic-partitions` / `decoder.topic-replicas` | | `3` / `1` (topics are created at startup if missing) |
| `spring.kafka.bootstrap-servers` | `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |

Producer: idempotent, `acks=all`, transactional id prefix `decoder-svc-${HOSTNAME}-`.

## Build, test, run

```bash
mvn -pl decoder-svc -am verify          # from the repository root
docker compose up -d --build kafka decoder-svc
docker compose run --rm ums             # UMS cycle with the decode stage in decoder-svc
```

Tests:

* `DecoderServiceContractTest` — the running service against embedded Kafka: every golden-master
  input file comes out on the topics exactly as the in-process decoder decodes it (both golden R00
  records on `usage.rejected`), keys, schema headers, counts, and `FAILED` files.
* `ArchitectureTest` — the shared `UmsServiceRules` (`ums-archrules`).
* `ums-contracts` — schema fingerprints/compatibility, wire format, hand-off.
* `ums-mediation` `KafkaDecoderContractTest` — the consumer side of the same contract.
* End to end: `ums-mediation/golden-master/compare.sh --runner golden-master/runners/kafka-compose.sh`.
