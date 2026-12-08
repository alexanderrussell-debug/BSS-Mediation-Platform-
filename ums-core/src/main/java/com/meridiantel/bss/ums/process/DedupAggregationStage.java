package com.meridiantel.bss.ums.process;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.meridiantel.bss.ums.core.UmsConstants;
import com.meridiantel.bss.ums.core.UsageRecord;

/**
 * The dedup + aggregate stage of one file for a caller that enriches somewhere else
 * (dedup-aggregation-svc, with the rest of the chain in UMS). Gives the same outcome as the
 * in-process chain in {@code StreamProcessor}:
 * <pre>
 *   isDuplicate -&gt; DUPLICATE
 *   data partial held by the aggregator -&gt; markProcessed, HELD
 *   otherwise -&gt; PASS (the aggregated session for a final partial); after enrichment the caller
 *                marks the PASS records that survived it (UMS-301: R10/R20 rejects stay unregistered)
 * </pre>
 * Records are evaluated in file order in <em>segments</em>. A segment ends before the first
 * record whose key equals the key of a PASS record of the same segment: in-process that record
 * would see the earlier one's {@code markProcessed}, so the caller must {@link FileRun#mark}
 * first. Without such repeats a file is one segment.
 * <p>
 * Changes are made to the shared {@link DuplicateChecker} / {@link PartialCdrAggregator} as the run
 * goes; {@link FileRun#rollback} undoes a run that is not committed ({@link FileRun#close}) and {@link FileRun#delta}
 * describes a finished one so it can be replayed ({@link #apply}). Only one run may be open at a
 * time.
 */
public final class DedupAggregationStage {

    public enum Outcome { PASS, DUPLICATE, HELD }

    /** @param record PASS: the record to enrich (the session record for a final partial); otherwise the input record */
    public record Result(int recordIndex, Outcome outcome, UsageRecord record) {
    }

    /**
     * What a finished run changed: the keys it registered and, per touched session key, the
     * partials held afterwards (null = none). Applying it again is a no-op.
     */
    public record Delta(List<String> addedKeys, Map<String, List<UsageRecord>> sessions) {
    }

    private final DuplicateChecker dedup;
    private final PartialCdrAggregator aggregator;

    public DedupAggregationStage(DuplicateChecker dedup, PartialCdrAggregator aggregator) {
        this.dedup = dedup;
        this.aggregator = aggregator;
    }

    /**
     * @param recordIndexes position of each record in the file (strictly increasing)
     * @param records the validated, normalised records of the file, in file order
     */
    public FileRun open(int[] recordIndexes, List<UsageRecord> records) {
        if (recordIndexes.length != records.size()) {
            throw new IllegalArgumentException(recordIndexes.length + " indexes for " + records.size() + " records");
        }
        return new FileRun(recordIndexes.clone(), new ArrayList<>(records));
    }

    /** Replays a {@link Delta} (idempotent). */
    public void apply(Delta delta) {
        for (String k : delta.addedKeys()) {
            dedup.markKey(k);
        }
        for (Map.Entry<String, List<UsageRecord>> e : delta.sessions().entrySet()) {
            aggregator.restore(e.getKey(), e.getValue());
        }
    }

    public final class FileRun {

        private final int[] indexes;
        private final List<UsageRecord> records;
        private int cursor;
        private int segment = -1;
        private boolean awaitingMarks;
        private boolean closed;
        private final Map<Integer, Result> pass = new LinkedHashMap<>();
        private final Set<String> addedKeys = new LinkedHashSet<>();
        private final Map<String, List<UsageRecord>> sessionsBefore = new LinkedHashMap<>();

        private FileRun(int[] indexes, List<UsageRecord> records) {
            this.indexes = indexes;
            this.records = records;
        }

        /** Number of the segment last returned by {@link #nextSegment} (-1 before the first). */
        public int segment() {
            return segment;
        }

        public boolean awaitingMarks() {
            return awaitingMarks;
        }

        /** All records evaluated and the last segment marked. */
        public boolean done() {
            return cursor == records.size() && !awaitingMarks;
        }

        /** Evaluates the next segment. The caller must {@link #mark} it before asking for another. */
        public List<Result> nextSegment() {
            if (closed || awaitingMarks || done() && segment >= 0) {
                throw new IllegalStateException("segment " + segment + " not marked or run finished");
            }
            segment++;
            pass.clear();
            Set<String> passKeys = new HashSet<>();
            List<Result> out = new ArrayList<>();
            while (cursor < records.size()) {
                UsageRecord u = records.get(cursor);
                String key = dedup.keyOf(u);
                if (passKeys.contains(key)) {
                    break;
                }
                int idx = indexes[cursor];
                if (dedup.isDuplicate(u)) {
                    out.add(new Result(idx, Outcome.DUPLICATE, u));
                } else if (UmsConstants.RT_DATA.equals(u.getRecordType())) {
                    String sk = PartialCdrAggregator.sessionKey(u);
                    if (!sessionsBefore.containsKey(sk)) {
                        sessionsBefore.put(sk, aggregator.session(sk));
                    }
                    UsageRecord session = aggregator.add(u);
                    if (session == null) {
                        // held in pending.ser: a repeat of this partial is a duplicate
                        if (dedup.markProcessed(u)) {
                            addedKeys.add(key);
                        }
                        out.add(new Result(idx, Outcome.HELD, u));
                    } else {
                        passKeys.add(dedup.keyOf(session));
                        out.add(pass(new Result(idx, Outcome.PASS, session)));
                    }
                } else {
                    passKeys.add(key);
                    out.add(pass(new Result(idx, Outcome.PASS, u)));
                }
                cursor++;
            }
            awaitingMarks = true;
            return Collections.unmodifiableList(out);
        }

        private Result pass(Result r) {
            pass.put(r.recordIndex(), r);
            return r;
        }

        /**
         * Registers the PASS records of the current segment that passed enrichment.
         * @param recordIndexes in file order
         * @return per index, false if the key was already registered (counted as a duplicate)
         */
        public boolean[] mark(List<Integer> recordIndexes) {
            if (closed || !awaitingMarks) {
                throw new IllegalStateException("segment " + segment + " is not waiting for marks");
            }
            for (Integer i : recordIndexes) {
                if (!pass.containsKey(i)) {
                    throw new IllegalArgumentException("record " + i + " is not a PASS record of segment " + segment);
                }
            }
            boolean[] marked = new boolean[recordIndexes.size()];
            for (int i = 0; i < marked.length; i++) {
                UsageRecord u = pass.get(recordIndexes.get(i)).record();
                marked[i] = dedup.markProcessed(u);
                if (marked[i]) {
                    addedKeys.add(dedup.keyOf(u));
                }
            }
            awaitingMarks = false;
            return marked;
        }

        /** The changes of a finished run. */
        public Delta delta() {
            if (!done()) {
                throw new IllegalStateException("run not finished");
            }
            Map<String, List<UsageRecord>> sessions = new LinkedHashMap<>();
            for (String sk : sessionsBefore.keySet()) {
                sessions.put(sk, aggregator.session(sk));
            }
            return new Delta(new ArrayList<>(addedKeys), sessions);
        }

        /** The run is committed: {@link #rollback} does nothing any more. */
        public void close() {
            closed = true;
        }

        /** Undoes the run's changes to the shared state (unless {@link #close closed}). */
        public void rollback() {
            if (closed) {
                return;
            }
            for (String k : addedKeys) {
                dedup.forget(k);
            }
            for (Map.Entry<String, List<UsageRecord>> e : sessionsBefore.entrySet()) {
                aggregator.restore(e.getKey(), e.getValue());
            }
            closed = true;
        }
    }
}
