package com.meridiantel.bss.ums.svc.dedup.stage;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.process.DedupAggregationStage.Delta;
import com.meridiantel.bss.ums.state.StateStore;
import com.meridiantel.bss.ums.state.UsageRecordCodec;

/**
 * dedup-journal.ser payload v1 (kind DEDUPJOURNAL): int count, then per entry fileId, sourceStream,
 * sourceFile, committed, segment, error, marked (int n + n booleans), added keys (int n + strings),
 * sessions (int n, then key + int parts (-1 = none) + parts as {@link UsageRecordCodec} records).
 */
public class JournalCodec implements StateStore.Codec<List<JournalEntry>> {

    public String kind() {
        return "DEDUPJOURNAL";
    }

    public void write(DataOutputStream out, List<JournalEntry> entries) throws IOException {
        out.writeInt(entries.size());
        for (JournalEntry e : entries) {
            StateStore.writeString(out, e.fileId());
            StateStore.writeString(out, e.sourceStream());
            StateStore.writeString(out, e.sourceFile());
            out.writeBoolean(e.committed());
            out.writeInt(e.segment());
            StateStore.writeString(out, e.error());
            out.writeInt(e.marked().size());
            for (Boolean b : e.marked()) {
                out.writeBoolean(b);
            }
            out.writeInt(e.delta().addedKeys().size());
            for (String k : e.delta().addedKeys()) {
                StateStore.writeString(out, k);
            }
            out.writeInt(e.delta().sessions().size());
            for (Map.Entry<String, List<UsageRecord>> s : e.delta().sessions().entrySet()) {
                StateStore.writeString(out, s.getKey());
                List<UsageRecord> parts = s.getValue();
                out.writeInt(parts == null ? -1 : parts.size());
                if (parts != null) {
                    for (UsageRecord u : parts) {
                        UsageRecordCodec.write(out, u);
                    }
                }
            }
        }
    }

    public List<JournalEntry> read(DataInputStream in, int version) throws IOException {
        int n = in.readInt();
        List<JournalEntry> entries = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            String fileId = StateStore.readString(in);
            String stream = StateStore.readString(in);
            String file = StateStore.readString(in);
            boolean committed = in.readBoolean();
            int segment = in.readInt();
            String error = StateStore.readString(in);
            int m = in.readInt();
            List<Boolean> marked = new ArrayList<>(m);
            for (int j = 0; j < m; j++) {
                marked.add(in.readBoolean());
            }
            int k = in.readInt();
            List<String> keys = new ArrayList<>(k);
            for (int j = 0; j < k; j++) {
                keys.add(StateStore.readString(in));
            }
            int s = in.readInt();
            Map<String, List<UsageRecord>> sessions = new LinkedHashMap<>();
            for (int j = 0; j < s; j++) {
                String key = StateStore.readString(in);
                int parts = in.readInt();
                List<UsageRecord> l = null;
                if (parts >= 0) {
                    l = new ArrayList<>(parts);
                    for (int p = 0; p < parts; p++) {
                        l.add(UsageRecordCodec.read(in));
                    }
                }
                sessions.put(key, l);
            }
            entries.add(new JournalEntry(fileId, stream, file, committed, segment, marked, error, new Delta(keys, sessions)));
        }
        return entries;
    }

    public List<JournalEntry> fromLegacy(Object legacy) throws IOException {
        throw new IOException("dedup-journal.ser has no legacy (Java serialization) format");
    }
}
