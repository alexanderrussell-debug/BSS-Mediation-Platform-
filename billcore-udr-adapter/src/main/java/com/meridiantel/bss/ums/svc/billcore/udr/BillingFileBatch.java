package com.meridiantel.bss.ums.svc.billcore.udr;

import java.util.List;

import com.meridiantel.bss.ums.core.UsageRecord;

/** Complete postpaid record batch for one source input file, ordered by recordIndex. */
public record BillingFileBatch(
        String handoffId,
        String sourceStream,
        String sourceFile,
        String timezone,
        List<UsageRecord> records) {
}
