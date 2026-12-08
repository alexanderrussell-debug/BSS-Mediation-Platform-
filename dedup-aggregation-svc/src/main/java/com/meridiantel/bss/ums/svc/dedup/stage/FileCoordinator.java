package com.meridiantel.bss.ums.svc.dedup.stage;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.process.DedupAggregationStage.Delta;
import com.meridiantel.bss.ums.process.DedupAggregationStage.FileRun;
import com.meridiantel.bss.ums.process.DedupAggregationStage.Result;
import com.meridiantel.bss.ums.svc.dedup.DedupProperties;

/**
 * Runs files through the stage one at a time, in the order they are complete: the dedup keys and
 * pending partials are shared by all streams, so a file sees every file committed before it, as
 * in-process. Per file:
 * <pre>
 *   records (usage.normalized) -&gt; OPEN segment 0 + its results
 *   marks of segment n         -&gt; OPEN segment n+1 + results, or COMMITTED (state saved)
 *   no marks within dedup.open-file-timeout, or an error -&gt; rollback, FAILED
 * </pre>
 * Not thread-safe: called from the single Kafka loop thread.
 */
@Component
public class FileCoordinator {

    private static final Logger log = LoggerFactory.getLogger(FileCoordinator.class);

    public enum Status { OPEN, COMMITTED, FAILED }

    /** One usage.dedup.files event and the usage.deduped results it announces. */
    public record Progress(String fileId, String sourceStream, String sourceFile, int segment, Status status,
            List<Result> results, List<Boolean> marked, String error) {
    }

    /**
     * @param out      events to publish, in order, in one transaction
     * @param finished files whose input is fully handled (their usage.normalized offsets may be committed)
     */
    public record Step(List<Progress> out, Set<String> finished) {
        static Step none() {
            return new Step(List.of(), Set.of());
        }
    }

    private static final class Incoming {
        final String fileId;
        final int recordCount;
        final TreeMap<Integer, UsageRecord> records = new TreeMap<>();
        final long since;

        Incoming(String fileId, int recordCount, long since) {
            this.fileId = fileId;
            this.recordCount = recordCount;
            this.since = since;
        }

        String stream() {
            return records.firstEntry().getValue().getSourceStream();
        }

        String file() {
            return records.firstEntry().getValue().getSourceFile();
        }
    }

    private final StageState state;
    private final long timeoutMs;
    private final Map<String, Incoming> incomplete = new HashMap<>();
    private final Deque<Incoming> ready = new ArrayDeque<>();
    private Incoming open;
    private FileRun run;
    private long lastActivity;

    public FileCoordinator(StageState state, DedupProperties p) {
        this.state = state;
        this.timeoutMs = p.openFileTimeout().toMillis();
    }

    public Step onRecord(String fileId, int recordIndex, int recordCount, UsageRecord u, long now) {
        if (state.journaled(fileId) != null || open != null && open.fileId.equals(fileId) || isReady(fileId)) {
            log.debug("Ignoring redelivered record " + recordIndex + " of " + fileId);
            return new Step(List.of(), state.journaled(fileId) != null ? Set.of(fileId) : Set.of());
        }
        Incoming in = incomplete.computeIfAbsent(fileId, id -> new Incoming(id, recordCount, now));
        in.records.putIfAbsent(recordIndex, u);
        if (in.records.size() < in.recordCount) {
            return Step.none();
        }
        incomplete.remove(fileId);
        ready.add(in);
        List<Progress> out = new ArrayList<>();
        Set<String> finished = new LinkedHashSet<>();
        openNext(now, out, finished);
        return new Step(out, finished);
    }

    public Step onMarks(String fileId, int segment, List<Integer> recordIndexes, long now) {
        if (open != null && open.fileId.equals(fileId) && run.segment() == segment && run.awaitingMarks()) {
            List<Progress> out = new ArrayList<>();
            Set<String> finished = new LinkedHashSet<>();
            try {
                boolean[] m = run.mark(recordIndexes);
                List<Boolean> marked = new ArrayList<>(m.length);
                for (boolean b : m) {
                    marked.add(b);
                }
                if (run.done()) {
                    Delta delta = run.delta();
                    JournalEntry e = new JournalEntry(fileId, open.stream(), open.file(), true, segment + 1, marked, null, delta);
                    state.finish(e);
                    run.close();
                    out.add(progress(e));
                    log.info("Committed " + open.stream() + "/" + open.file() + " (" + open.records.size() + " records, "
                            + (segment + 1) + " segment(s))");
                    finished.add(fileId);
                    open = null;
                    run = null;
                } else {
                    List<Result> results = run.nextSegment();
                    lastActivity = now;
                    out.add(new Progress(fileId, open.stream(), open.file(), run.segment(), Status.OPEN, results, marked, null));
                }
            } catch (IOException | RuntimeException e) {
                fail("dedup-aggregation-svc could not process " + open.file() + ": " + e, out, finished);
            }
            openNext(now, out, finished);
            return new Step(out, finished);
        }
        JournalEntry e = state.journaled(fileId);
        if (e != null && (!e.committed() || e.segment() == segment + 1)) {
            // marks redelivered after the file finished: answer again
            return new Step(List.of(progress(e)), Set.of());
        }
        log.warn("Ignoring marks of " + fileId + " segment " + segment + " (no such open segment)");
        return Step.none();
    }

    /** Fails the open file if its marks are overdue, drops records of a file that never completed. */
    public Step tick(long now) {
        List<Progress> out = new ArrayList<>();
        Set<String> finished = new LinkedHashSet<>();
        if (open != null && now - lastActivity > timeoutMs) {
            fail("no marks for segment " + run.segment() + " of " + open.file() + " within " + timeoutMs + " ms", out, finished);
            openNext(now, out, finished);
        }
        for (Incoming in : new ArrayList<>(incomplete.values())) {
            if (now - in.since > timeoutMs) {
                log.warn("Dropping " + in.fileId + ": " + in.records.size() + " of " + in.recordCount + " records arrived");
                incomplete.remove(in.fileId);
                finished.add(in.fileId);
            }
        }
        return out.isEmpty() && finished.isEmpty() ? Step.none() : new Step(out, finished);
    }

    /** Forgets everything not finished (the Kafka loop restarts from the committed offsets). */
    public void reset() {
        if (run != null) {
            run.rollback();
        }
        open = null;
        run = null;
        ready.clear();
        incomplete.clear();
    }

    /** Files received but not finished (open, ready or incomplete). */
    public int backlog() {
        return incomplete.size() + ready.size() + (open == null ? 0 : 1);
    }

    private boolean isReady(String fileId) {
        for (Incoming in : ready) {
            if (in.fileId.equals(fileId)) {
                return true;
            }
        }
        return false;
    }

    private void openNext(long now, List<Progress> out, Set<String> finished) {
        while (open == null && !ready.isEmpty()) {
            open = ready.poll();
            int[] idx = new int[open.records.size()];
            int i = 0;
            for (Integer k : open.records.keySet()) {
                idx[i++] = k;
            }
            try {
                run = state.stage().open(idx, new ArrayList<>(open.records.values()));
                List<Result> results = run.nextSegment();
                lastActivity = now;
                out.add(new Progress(open.fileId, open.stream(), open.file(), 0, Status.OPEN, results, List.of(), null));
            } catch (RuntimeException e) {
                fail("dedup-aggregation-svc could not process " + open.file() + ": " + e, out, finished);
            }
        }
    }

    private void fail(String error, List<Progress> out, Set<String> finished) {
        log.error("FAILED " + open.stream() + "/" + open.file() + ": " + error);
        if (run != null) {
            run.rollback();
        }
        JournalEntry e = JournalEntry.failed(open.fileId, open.stream(), open.file(), run == null ? 0 : run.segment(), error);
        try {
            state.finish(e);
        } catch (IOException ex) {
            log.error("Could not journal FAILED " + open.fileId, ex);
        }
        out.add(progress(e));
        finished.add(open.fileId);
        open = null;
        run = null;
    }

    private static Progress progress(JournalEntry e) {
        return new Progress(e.fileId(), e.sourceStream(), e.sourceFile(), e.segment(),
                e.committed() ? Status.COMMITTED : Status.FAILED, List.of(), e.marked(), e.error());
    }
}
