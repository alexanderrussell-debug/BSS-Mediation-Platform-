package com.meridiantel.bss.ums.svc.dedup.stage;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.meridiantel.bss.ums.process.DedupAggregationStage;
import com.meridiantel.bss.ums.process.DuplicateChecker;
import com.meridiantel.bss.ums.process.PartialCdrAggregator;
import com.meridiantel.bss.ums.state.StateStore;
import com.meridiantel.bss.ums.svc.dedup.DedupProperties;

/**
 * The stage's durable state in {@code dedup.state-dir}: dedup.ser and pending.ser (the files UMS
 * keeps in data/state, same UMSSTATE format, so they can be copied over when switching
 * ums.dedup.mode) and dedup-journal.ser, the last finished files.
 * <p>
 * A commit writes the journal entry first, then dedup.ser and pending.ser. On startup the
 * committed journal entries are replayed onto the loaded state (their {@link DedupAggregationStage.Delta}
 * is idempotent), so a crash between the writes loses nothing.
 */
@Component
public class StageState {

    private static final Logger log = LoggerFactory.getLogger(StageState.class);

    private final DuplicateChecker dedup = new DuplicateChecker();
    private final PartialCdrAggregator aggregator = new PartialCdrAggregator();
    private final DedupAggregationStage stage = new DedupAggregationStage(dedup, aggregator);
    private final StateStore<List<JournalEntry>> journalStore;
    private final int journalEntries;
    private final LinkedHashMap<String, JournalEntry> journal = new LinkedHashMap<>();

    public StageState(DedupProperties p) {
        File dir = new File(p.stateDir());
        if (!dir.isDirectory() && !dir.mkdirs()) {
            throw new UncheckedIOException(new IOException("cannot create state dir " + dir));
        }
        dedup.setStateFile(new File(dir, "dedup.ser").getPath());
        aggregator.setStateFile(new File(dir, "pending.ser").getPath());
        journalStore = new StateStore<>(new File(dir, "dedup-journal.ser").getPath(), new JournalCodec());
        journalEntries = p.journalEntries();
        try {
            dedup.load();
            aggregator.load();
            List<JournalEntry> loaded = journalStore.load();
            if (loaded != null) {
                for (JournalEntry e : loaded) {
                    journal.put(e.fileId(), e);
                    if (e.committed()) {
                        stage.apply(e.delta());
                    }
                }
                log.info("Replayed " + loaded.size() + " journal entries");
            }
        } catch (IOException e) {
            // losing pending.ser means unbilled sessions: do not start with empty state
            throw new UncheckedIOException("cannot load dedup state from " + dir, e);
        }
        dedup.save();
        aggregator.save();
        log.info("Dedup state: " + dedup.size() + " keys, " + aggregator.pendingSessions() + " pending sessions");
    }

    public DedupAggregationStage stage() {
        return stage;
    }

    public JournalEntry journaled(String fileId) {
        return journal.get(fileId);
    }

    /** Records a finished file; for a committed one also saves dedup.ser and pending.ser. */
    public void finish(JournalEntry e) throws IOException {
        journal.remove(e.fileId());
        journal.put(e.fileId(), e);
        while (journal.size() > journalEntries) {
            journal.remove(journal.keySet().iterator().next());
        }
        try {
            journalStore.save(new ArrayList<>(journal.values()));
        } catch (IOException ex) {
            journal.remove(e.fileId());
            throw ex;
        }
        if (e.committed()) {
            dedup.save();
            aggregator.save();
        }
    }

    public int dedupKeys() {
        return dedup.size();
    }

    public int pendingSessions() {
        return aggregator.pendingSessions();
    }

    public boolean registered(String dedupKey) {
        return dedup.contains(dedupKey);
    }
}
