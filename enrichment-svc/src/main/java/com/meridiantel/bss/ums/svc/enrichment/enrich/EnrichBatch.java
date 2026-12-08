package com.meridiantel.bss.ums.svc.enrichment.enrich;

import java.util.List;

import com.meridiantel.bss.ums.core.UsageRecord;

/** One usage.enrich request: records of one stream file, in stream order. */
public record EnrichBatch(String batchId, String sourceStream, String sourceFile, String timezone,
        List<UsageRecord> records) {
}
