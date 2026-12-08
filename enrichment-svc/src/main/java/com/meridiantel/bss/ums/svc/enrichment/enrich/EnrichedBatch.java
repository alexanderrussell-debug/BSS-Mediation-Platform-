package com.meridiantel.bss.ums.svc.enrichment.enrich;

import java.util.List;

import com.meridiantel.bss.ums.core.UsageRecord;

/**
 * Result of an {@link EnrichBatch}: one outcome per input record, same order. If {@code failure}
 * is set (an unexpected error, which in ums-mediation stops the whole file) there are no outcomes.
 */
public record EnrichedBatch(EnrichBatch request, List<Outcome> outcomes, String failure) {

    /** The enriched record, or the reject (R10 / R20) it raised. */
    public record Outcome(UsageRecord record, String rejectCode, String rejectReason) {

        public boolean rejected() {
            return rejectCode != null;
        }
    }
}
