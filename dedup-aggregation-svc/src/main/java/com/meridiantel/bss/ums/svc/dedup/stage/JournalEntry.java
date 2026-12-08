package com.meridiantel.bss.ums.svc.dedup.stage;

import java.util.List;
import java.util.Map;

import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.process.DedupAggregationStage.Delta;

/**
 * A finished file in dedup-journal.ser.
 * @param committed true: COMMITTED with {@link #delta}; false: FAILED (nothing kept)
 * @param segment   segment of the final usage.dedup.files event (COMMITTED: one past the last segment)
 * @param marked    answer to the last segment's marks (replayed if they are redelivered)
 * @param error     FAILED only
 */
public record JournalEntry(String fileId, String sourceStream, String sourceFile, boolean committed, int segment,
        List<Boolean> marked, String error, Delta delta) {

    static JournalEntry failed(String fileId, String sourceStream, String sourceFile, int segment, String error) {
        return new JournalEntry(fileId, sourceStream, sourceFile, false, segment, List.of(), error,
                new Delta(List.of(), Map.<String, List<UsageRecord>>of()));
    }
}
