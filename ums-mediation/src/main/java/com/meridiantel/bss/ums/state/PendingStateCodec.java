package com.meridiantel.bss.ums.state;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.meridiantel.bss.ums.core.UsageRecord;

/**
 * pending.ser payload v1: int sessions; per session the aggregation key, int partial count and
 * each partial as a {@link UsageRecordCodec} field list.
 */
public class PendingStateCodec implements StateStore.Codec<Map<String, List<UsageRecord>>> {

    public String kind() {
        return "PENDING";
    }

    public void write(DataOutputStream out, Map<String, List<UsageRecord>> pending) throws IOException {
        out.writeInt(pending.size());
        for (Map.Entry<String, List<UsageRecord>> e : pending.entrySet()) {
            StateStore.writeString(out, e.getKey());
            out.writeInt(e.getValue().size());
            for (UsageRecord u : e.getValue()) {
                UsageRecordCodec.write(out, u);
            }
        }
    }

    public Map<String, List<UsageRecord>> read(DataInputStream in, int version) throws IOException {
        int sessions = in.readInt();
        Map<String, List<UsageRecord>> pending = new HashMap<>();
        for (int i = 0; i < sessions; i++) {
            String key = StateStore.readString(in);
            int parts = in.readInt();
            List<UsageRecord> list = new ArrayList<>(parts);
            for (int j = 0; j < parts; j++) {
                list.add(UsageRecordCodec.read(in));
            }
            pending.put(key, list);
        }
        return pending;
    }

    public Map<String, List<UsageRecord>> fromLegacy(Object legacy) throws IOException {
        if (!(legacy instanceof Map)) {
            throw new IOException("legacy pending state is " + legacy.getClass().getName() + ", expected a HashMap");
        }
        Map<String, List<UsageRecord>> pending = new HashMap<>();
        for (Map.Entry<?, ?> e : ((Map<?, ?>) legacy).entrySet()) {
            List<UsageRecord> list = new ArrayList<>();
            for (Object o : (List<?>) e.getValue()) {
                list.add((UsageRecord) o);
            }
            pending.put((String) e.getKey(), list);
        }
        return pending;
    }
}
