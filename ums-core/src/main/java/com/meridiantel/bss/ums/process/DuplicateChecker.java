package com.meridiantel.bss.ums.process;

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.meridiantel.bss.ums.core.UmsConstants;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.state.DedupStateCodec;
import com.meridiantel.bss.ums.state.StateStore;

/**
 * Duplicate detection across all streams. Keys are kept in memory and saved to
 * state/dedup.ser (versioned {@link StateStore} format) after each file.
 * <p>
 * Two-phase (UMS-301): {@link #isDuplicate} only checks; {@link #markProcessed} registers the key
 * once the record has passed enrichment (or is held as a partial). A record rejected by
 * enrichment is never registered, so it can be recycled.
 *
 * TODO purge keys older than 90 days (UMS-355). Heap is 6 GB now because of this.
 */
public class DuplicateChecker {

    private static final Logger log = LoggerFactory.getLogger(DuplicateChecker.class);

    private String stateFile;
    private Set<String> keys = new HashSet<>();

    public synchronized void load() throws IOException {
        Set<String> loaded = store().load();
        if (loaded == null) {
            log.info("No dedup state at " + stateFile + ", starting empty");
            return;
        }
        keys = loaded;
        log.info("Loaded " + keys.size() + " dedup keys");
    }

    public synchronized void save() {
        try {
            store().save(keys);
        } catch (Exception e) {
            log.error("Could not save dedup state", e);
        }
    }

    /** @return true if the record was already processed. Does not register it. */
    public synchronized boolean isDuplicate(UsageRecord u) {
        String k = key(u);
        if (keys.contains(k)) {
            log.debug("Duplicate: " + k);
            return true;
        }
        return false;
    }

    /**
     * Registers the record as processed.
     * @return false if it was already registered (a duplicate that raced past {@link #isDuplicate})
     */
    public synchronized boolean markProcessed(UsageRecord u) {
        String k = key(u);
        if (!keys.add(k)) {
            log.debug("Duplicate: " + k);
            return false;
        }
        return true;
    }

    protected String key(UsageRecord u) {
        String t = u.getRecordType();
        if (UmsConstants.RT_DATA.equals(t)) {
            return t + "|" + u.getChargingId() + "|" + u.getPartialSeq();
        } else if (UmsConstants.RT_SMS_MO.equals(t)) {
            return t + "|" + u.getServedMsisdn() + "|" + u.getOtherParty() + "|" + u.getStartTime().getTime();
        }
        return t + "|" + u.getServedMsisdn() + "|" + u.getStartTime().getTime() + "|" + u.getDurationSec() + "|" + u.getNodeId();
    }

    /** The key {@link #isDuplicate} / {@link #markProcessed} use for the record. */
    public String keyOf(UsageRecord u) {
        return key(u);
    }

    public synchronized boolean contains(String key) {
        return keys.contains(key);
    }

    /** Registers a key directly (replaying a committed change). */
    public synchronized boolean markKey(String key) {
        return keys.add(key);
    }

    /** Removes a key registered by a change that was not committed. */
    public synchronized void forget(String key) {
        keys.remove(key);
    }

    public synchronized int size() {
        return keys.size();
    }

    private StateStore<Set<String>> store() {
        return new StateStore<>(stateFile, new DedupStateCodec());
    }

    public void setStateFile(String stateFile) { this.stateFile = stateFile; }
}
