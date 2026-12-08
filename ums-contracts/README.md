# ums-contracts

Wire contracts between UMS services: Kafka topic names, versioned Avro schemas, the codec, the
`UsageRecord` ⇄ Avro mapping (`UsageRecordMapper`, `EnrichmentMapper` for the enrichment fields), and the collector → decoder-svc hand-off. Plain Java (Avro only, no Spring).

## Schemas

`src/main/avro/*.avsc` generate the Java classes (`com.meridiantel.bss.ums.avro`). Every released
version is frozen under `src/main/resources/schemas/<topic>/v<N>.avsc`; `SchemaVersions` holds the
current version per topic.

To change a schema:

1. Edit `src/main/avro`, copy the full schema to `schemas/<topic>/v<N+1>.avsc`, bump `SchemaVersions`.
2. Only backward- and forward-compatible changes (new fields with defaults, no removals/renames).
   `SchemaContractTest` fails otherwise, and if a released file changes (pinned fingerprints).
3. Never edit a released `v<N>.avsc`.

## Wire format

Kafka value = Avro single-object encoding (`C3 01`, 8-byte CRC-64-AVRO fingerprint, binary body),
`UmsWireCodec.USAGE_RAW / USAGE_REJECTED / USAGE_FILES / USAGE_ENRICH / USAGE_ENRICHED / USAGE_ENRICHED_BATCHES`. Header `ums-schema: <topic>/v<N>`. Key
`<stream>/<file>` (`UmsTopics.key`). A reader can decode any released version of its topic.

## Hand-off

`DecoderHandoff`: `<inbox>/<id>/handoff.properties` (`version=1`, `stream`, `type`, `file`,
`timezone`, `country`) plus the raw file, published by an atomic rename from `.<id>.tmp`.
