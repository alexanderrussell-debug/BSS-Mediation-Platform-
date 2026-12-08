# Known issues

Tracked in JIRA project UMS. Listed here because Revenue Assurance and Ops keep asking.

| Ticket | Issue | Workaround |
|---|---|---|
| UMS-301 | Subscribers activated during the day are unknown until the nightly restart → usage rejected R10 | Ops copies R10 lines back into the input directory the next morning ("recycling"). Recycled records were swallowed as duplicates — **fixed in 6.0** (two-phase dedup) |
| UMS-355 | Duplicate-key store is never purged; heap raised from 2 GB to 6 GB over the years | Restart nightly. Purge job planned |
| UMS-390 | Data sessions whose final CDR never arrives stay in `pending.ser` forever and are never billed | None. ~200 sessions/month |
| UMS-412 | Adding a field to `UsageRecord` makes `pending.ser` unreadable → pending sessions lost | **Fixed in 6.0**: versioned state format, 5.2 files migrated on first start |
| UMS-433 | Intermittent R00 / R02 rejects on MSC streams in the busy hour ("Unparseable date", dates in 2002) | **Fixed in 6.0**: `DateUtil` formatters are per thread (shared `SimpleDateFormat` race) |
| UMS-460 | BillCore occasionally raises a file sequence gap alarm for MSC_ID | BillCore team acknowledges the gap manually |
| RA-2024-031 | Revenue Assurance: billed data volume is ~0.4% below PGW interface counters, concentrated on heavy-usage postpaid plans | **Fixed in 6.0**: sessions over 2 GB overflowed an `int` and were dropped as zero usage |
| RA-2025-007 | Customer complaints about Makassar call times on itemised bills being one hour off | 6.0 fixes the cross-thread zone bleed in `DateUtil`. Still open: `MscBerDecoder` ignores the BER `+0800` offset and reads Makassar (WITA) times in the stream zone Asia/Jakarta, so DWH/OCS `START_UTC` is one hour late (fix needs a per-record zone) |
| SEC-2023-118 | Audit finding: FTP (not SFTP) to network elements, plain-text passwords in `ums.properties` and `smsc_pull.pl` | **6.0**: MSC collection over SFTP, credentials from the environment. `smsc_pull.pl` defaults to SFTP; `SMSC_PROTOCOL=ftp` remains until the SMSC offers SFTP |
| SEC-2024-022 | Scan flags Log4j 1.x, Spring 3.2, Quartz 1.8, Commons Net 2.2 as end-of-life | **Fixed in 6.0**: Spring Boot 3.5, Logback, JSch; Quartz and Commons Net removed |
| UMS-500 | Build requires JDK 7/8 — the new Jenkins agents (JDK 17) cannot build UMS | **6.0** builds and runs on JDK 21 |
| UMS-512 | No HA, single VM. Outage > 12h loses SMSC records | DR plan is "restore VM from backup" |
