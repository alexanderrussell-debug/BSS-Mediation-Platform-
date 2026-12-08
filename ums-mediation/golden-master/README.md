# UMS golden master

A captured set of UMS 5.2.1 outputs for a fixed input under a fixed clock, plus a field-by-field
comparator, so any re-implementation (Java upgrade, the new microservices) can be checked against
what production does today.

```
golden-master/
  Dockerfile.golden       ../Dockerfile + libfaketime (build: maven:3.9-eclipse-temurin-21, runtime: JRE 21;
                          the goldens were captured from UMS 5.2.1 on JRE 8 with the previous revision)
  container-run.sh        in-container driver: gen-samples / run-once under the frozen clock
  capture.sh              build image, capture, write golden/ (+ optional --verify N)
  compare.sh              run an implementation under test on golden/input and GoldenDiff it
  runners/legacy-docker.sh  runner for the ums-golden image (the current code, decode in-process)
  runners/kafka-compose.sh  same image with ums.decode.mode=kafka against Kafka + decoder-svc
                          (../docker-compose.yml)
  GoldenDiff.java         field-by-field comparator (Java 7, compiled + unit-tested by mvn test)
  GoldenDiffTest.java     unit tests for the comparator
  golden/
    MANIFEST.txt          clock, TZ, mode, source commit, JRE, sha256 of every golden file
    input/<STREAM>/*      the exact generated input (MSC_SG, MSC_ID .ber; PGW_SG .csv; SMSC_SG .txt)
    output/billing/UDR_*.dat  output/dwh/DWH_*.csv  output/ocs/OCS_*.txt
    output/fraud/FMS_*.txt    output/reject/REJ_*.txt
    audit/control_totals_20250615.csv
```

## Fixed clock

`SampleCdrGenerator` derives its "yesterday" base date from `Calendar.getInstance()`; the engine
stamps file names, UDR headers and control totals with `new Date()`. Instead of changing shipped
code, the image preloads **libfaketime** with a *frozen* clock: `GM_FAKETIME="2025-06-15 10:00:00"`
in `TZ=Asia/Singapore` (`FAKETIME_DONT_FAKE_MONOTONIC=1`, so JVM timers still work). With the
clock pinned, the generator's record content is deterministic and so are the outputs.

Goldens are captured in **serial** mode (`GM_MODE=serial`, default): one `bin/ums.sh run-once`
per stream in `MSC_SG,MSC_ID,PGW_SG,SMSC_SG` order, selected through the standard
`conf/ums.properties` override (`ums.streams=<one stream>`). Production runs all streams
concurrently, and then the shared `DateUtil` formatter races (UMS-433 / RA-2025-007), so
concurrent output is not reproducible: three `GM_MODE=concurrent` runs differed from the golden
by 8, 23 and 30 fields/records/files (wrong `START_LOCAL`/`START_UTC`, missing and extra records). Use
`GM_MODE=concurrent compare.sh` to observe that, never to capture.

Serial capture is reproducible: two re-runs via `compare.sh` reported `RESULT: IDENTICAL`
(20 files, 75 records, 908 fields).

## Recapture

```sh
cd ums-mediation                          # capture.sh builds the image from the repository root
golden-master/capture.sh --verify 2      # build image, capture, then re-run twice and require IDENTICAL
git add golden-master/golden && git diff --cached --stat
```

Recapture only when the *legacy* behaviour is meant to change; review the golden diff like code.
Options (env): `GM_FAKETIME`, `GM_STREAMS`, `GM_IMAGE`, and when Docker Hub / Maven Central are
rate limited `GM_BUILD_IMAGE=mirror.gcr.io/library/maven:3.9-eclipse-temurin-21`,
`GM_RUNTIME_IMAGE=mirror.gcr.io/library/eclipse-temurin:21-jre`,
`GM_MAVEN_MIRROR=https://maven-central.storage-download.googleapis.com/maven2/`.

Do **not** recapture with the Java 21 build to make `compare.sh` pass: the goldens are the 5.2.1
reference, and the 6.0 differences below are intended.

## Java 21 / Spring Boot 3 (6.0) against the goldens

`compare.sh` (serial) and three `GM_MODE=concurrent compare.sh` runs all report exactly the
RA-2024-031 difference and nothing else (20 files, 74 records, 897 fields compared):

| Where | Golden (5.2.1) | 6.0 |
|---|---|---|
| `UDR_PGW_SG_1.dat` / `DWH_PGW_SG_1.csv` | charging id 10002 missing | record `PGW_SG-4` (6591000007, 3 partials, 2,516,582,400 bytes = `0002457600` KB) present |
| `UDR_PGW_SG_1.dat` trailer | count 2, duration 7200, volume 665600 KB, checksum 1548602164 | count 3, duration 16800, volume 3123200 KB, checksum 0012898035 |
| control totals `PGW_SG01_..._0001.csv` | `FILTERED=1 WRITTEN=3 DURATION_SEC=7800 VOLUME_BYTES=702545920` | `FILTERED=0 WRITTEN=4 DURATION_SEC=17400 VOLUME_BYTES=3219128320` |

Concurrent runs now match the golden: the `DateUtil` race is gone. The RA-2025-007 `START_UTC`
offset for Makassar records (decoder, see below) is unchanged.

## Compare an implementation

```sh
golden-master/compare.sh                                   # today's UMS (runners/legacy-docker.sh)
golden-master/compare.sh --runner 'path/to/my-runner.sh'   # any implementation
golden-master/compare.sh --actual /path/to/outputs         # outputs produced elsewhere
```

A **runner** is any command invoked as `RUNNER <inputDir> <outputDir>`. It gets a fresh copy of
`golden/input` (`<inputDir>/<STREAM>/<file>`) and must write `<outputDir>/output/{billing,dwh,ocs,
fraud,reject}/...` and `<outputDir>/audit/control_totals_*.csv` in the UMS formats. `GM_FAKETIME`
and `TZ` (from `MANIFEST.txt`) are exported so it can pin its own clock. From Java, implement
`GoldenDiff.Runner` (or any class with `public void run(File, File)`) and pass
`--runner class:my.Runner` to `GoldenDiff`.

`GoldenDiff` parses every file into records and fields and reports, per field:

```
FIELD        output/billing/UDR_PGW_SG_2.dat D PGW_SG-1 [msisdn=6591000008 record=PGW_SG-1 chargingId=10003 seq=2] START_LOCAL: golden='20250614103200' actual='20250614183200'
MISSING      output/billing/UDR_MSC_SG_1.dat D MSC_SG-1 [msisdn=6591000001 record=MSC_SG-1 mscSeq=1] (record only in golden)
EXTRA / MISSING-FILE / EXTRA-FILE ...
RESULT: IDENTICAL | DIFFERENT      (exit 0 | 1; 2 = usage or runner error)
```

| File | Parsed as | Record key |
|---|---|---|
| `UDR_*.dat` | fixed width: H (seq, created, stream, version), D (13 fields, `BillingUdrWriter`), T (count, duration, volume KB, checksum) + record length | `RECORD_ID` (stream-pos) |
| `DWH_*.csv` | CSV by header | `SOURCE_STREAM-SOURCE_POS` |
| `OCS_*.txt` | `\|`: msisdn, type, start UTC, duration, volume, zone | msisdn, type, start |
| `FMS_*.txt` | `;`: msisdn, account, type, other party, start UTC, duration, volume, zone, partner | msisdn, type, start, other party |
| `REJ_*.txt` | `\|`: code, message, stream, file, pos, raw (remainder) | stream-pos |
| `control_totals_*.csv` | CSV by header | stream, file |

Identifiers are enriched from `golden/input`: PGW charging id + partial seq, MSC record sequence
(BER tag 0x89), SMSC message id.

**Normalised, and nothing else:** the run timestamp in output file names
(`UDR_MSC_SG_<yyyyMMddHHmmss>_1.dat` -> `UDR_MSC_SG_1.dat`), the date in
`control_totals_<yyyyMMdd>.csv`, the UDR header `CREATED` timestamp, control-totals `ELAPSED_MS`,
and directory components in file-name fields. File sequence numbers, record order keys, padding,
trailer checksums and every record field are compared verbatim. UDR header/trailer must be the
first/last line, a repeated CSV header is an extra record, and the number of control-totals files is compared.

## Known defects contained in the goldens

The golden master is **current behaviour, bugs included**. A correct new implementation will
*differ* from it in exactly these places; the regression tests (below) encode the *desired*
behaviour instead.

| Ticket | What the golden contains |
|---|---|
| RA-2024-031 | PGW charging id 10002 (6591000007, 3 partials, 2,516,582,400 bytes) is stitched with `int totalVolume`, overflows to -1,778,384,896 and is then dropped by `RecordFilter` as ZERO_USAGE: it is in no output file (`PGW_SG01_..._0001.csv` control totals: `FILTERED=1`). |
| UMS-301 | The R10 reject for unknown subscriber 6591999999 (`REJ_MSC_SG_1.txt`, MSC_SG-9). Its dedup key is already in `dedup.ser`, so recycling it is swallowed; the recycle step itself is only covered by `Ums301RecycledRejectsTest`. |
| RA-2025-007 | Makassar-switch records on MSC_ID (6281300000004/5, BER answer time `+0800`) are parsed in the stream zone Asia/Jakarta, so their `START_UTC` in DWH/OCS is 03:23/03:24 instead of 02:23/02:24 UTC. Root cause: `BerTlvReader.decodeTimestamp` drops the record offset (UMS-77) and `MscBerDecoder` parses in the stream zone; see `Ra2025007MscOffsetTest`. The cross-thread zone bleed of the shared `DateUtil` formatter is not in the serial goldens; see `Ra2025007TimezoneBleedTest`. |
| UMS-433 | Not in the goldens (serial capture avoids the race). Visible with `GM_MODE=concurrent`. |

## Regression tests (`-Pregression-tests`)

JUnit 5 tag `regression` (`com.meridiantel.bss.ums.RegressionTests.TAG`); run alone with
`mvn -f ums-mediation test -Pregression-tests` (after `mvn install` at the root) or, from the repository root, `docker build --target regression -f ums-mediation/golden-master/Dockerfile.golden .`.
All five failed on 5.2.1. The first four pass on 6.0 and run in the default `mvn test`.
`decode.Ra2025007MscOffsetTest` also carries tag `known-defect`: the decoder offset fix is a
follow-up (it changes billing semantics), so the default build excludes it and it still fails by
design under `-Pregression-tests`.

| Test | Ticket | Root cause | Failure on 5.2.1 |
|---|---|---|---|
| `process.Ums301RecycledRejectsTest` | UMS-301 | dedup key registered before enrichment rejects R10 (dedup-before-enrich) | recycled record counted `dup=1`, not billed |
| `util.Ums433DateUtilConcurrencyTest` | UMS-433 | shared cached `SimpleDateFormat` + per-call `setTimeZone` | ~50% of 800k concurrent parse/format calls wrong or throw (probabilistic) |
| `process.Ra2024031VolumeOverflowTest` | RA-2024-031 | `int totalVolume` overflow in `PartialCdrAggregator` | expected 2516582400, got -1778384896 |
| `util.Ra2025007TimezoneBleedTest` | RA-2025-007 | shared `SimpleDateFormat` keyed on pattern only: zone is last-writer-wins | Makassar 10:30 rendered as Jakarta 09:30 (deterministic interleaving) |
| `decode.Ra2025007MscOffsetTest` | RA-2025-007 | `BerTlvReader.decodeTimestamp` discards the TimeStamp UTC offset (UMS-77) and `MscBerDecoder` parses in the stream zone (Asia/Jakarta) | Makassar `+0800` answer times decoded 1 h late (03:23 instead of 02:23 UTC) |
