package com.meridiantel.bss.ums.process;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.state.PendingStateCodec;
import com.meridiantel.bss.ums.state.StateStore;

/**
 * Correlates partial data CDRs (same charging id) into one session record.
 * Partials wait in memory (persisted to state/pending.ser, versioned {@link StateStore} format)
 * until the final record arrives.
 *
 * TODO flush sessions whose final record never arrives (UMS-390) - they are never billed today.
 */
public class PartialCdrAggregator {

    private static final Logger log = LoggerFactory.getLogger(PartialCdrAggregator.class);

    private String stateFile;
    private Map pending = new HashMap(); // stream|chargingId -> List<UsageRecord>

    /**
     * @return the aggregated session record if u is the final partial, otherwise null (held)
     */
    public synchronized UsageRecord add(UsageRecord u) {
        String key = sessionKey(u);
        List parts = (List) pending.get(key);
        if (parts == null) {
            parts = new ArrayList();
        }
        parts.add(u);

        if (!u.isPartialFinal()) {
            pending.put(key, parts);
            return null;
        }
        pending.remove(key);

        Collections.sort(parts, new Comparator() {
            public int compare(Object a, Object b) {
                return ((UsageRecord) a).getPartialSeq() - ((UsageRecord) b).getPartialSeq();
            }
        });

        UsageRecord first = (UsageRecord) parts.get(0);
        long totalDuration = 0;
        long totalVolume = 0; // RA-2024-031: an int wrapped past 2 GB
        for (int i = 0; i < parts.size(); i++) {
            UsageRecord p = (UsageRecord) parts.get(i);
            totalDuration += p.getDurationSec();
            totalVolume += p.getVolumeBytes();
        }

        u.setStartTime(first.getStartTime());
        u.setDurationSec(totalDuration);
        u.setVolumeBytes(totalVolume);
        u.setPartialCount(parts.size());
        if (parts.size() > 1) {
            log.debug("Aggregated " + parts.size() + " partials for charging id " + u.getChargingId());
        }
        return u;
    }

    /** stream|chargingId, the key partials are correlated (and kept in pending.ser) by */
    public static String sessionKey(UsageRecord u) {
        return u.getSourceStream() + "|" + u.getChargingId();
    }

    /** @return a copy of the partials held for the session key, or null if none */
    public synchronized List<UsageRecord> session(String key) {
        List parts = (List) pending.get(key);
        return parts == null ? null : new ArrayList<UsageRecord>(parts);
    }

    /** Puts back the partials of a session key (null or empty removes it). */
    public synchronized void restore(String key, List<UsageRecord> parts) {
        if (parts == null || parts.isEmpty()) {
            pending.remove(key);
        } else {
            pending.put(key, new ArrayList(parts));
        }
    }

    public synchronized int pendingSessions() {
        return pending.size();
    }

    public synchronized void load() throws IOException {
        Map<String, List<UsageRecord>> loaded = store().load();
        if (loaded == null) return;
        pending = new HashMap(loaded);
        log.info("Loaded " + pending.size() + " pending data sessions");
    }

    public synchronized void save() {
        try {
            store().save(pending);
        } catch (Exception e) {
            log.error("Could not save pending partials", e);
        }
    }

    private StateStore<Map<String, List<UsageRecord>>> store() {
        return new StateStore<>(stateFile, new PendingStateCodec());
    }

    public void setStateFile(String stateFile) { this.stateFile = stateFile; }
}
