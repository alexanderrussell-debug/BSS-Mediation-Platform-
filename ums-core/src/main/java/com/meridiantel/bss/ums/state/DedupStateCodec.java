package com.meridiantel.bss.ums.state;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Collection;
import java.util.HashSet;
import java.util.Set;

/** dedup.ser payload v1: int count, then count key strings. */
public class DedupStateCodec implements StateStore.Codec<Set<String>> {

    public String kind() {
        return "DEDUP";
    }

    public void write(DataOutputStream out, Set<String> keys) throws IOException {
        out.writeInt(keys.size());
        for (String k : keys) {
            StateStore.writeString(out, k);
        }
    }

    public Set<String> read(DataInputStream in, int version) throws IOException {
        int n = in.readInt();
        Set<String> keys = new HashSet<>(Math.max(16, n * 2));
        for (int i = 0; i < n; i++) {
            keys.add(StateStore.readString(in));
        }
        return keys;
    }

    public Set<String> fromLegacy(Object legacy) throws IOException {
        if (!(legacy instanceof Collection)) {
            throw new IOException("legacy dedup state is " + legacy.getClass().getName() + ", expected a HashSet");
        }
        Set<String> keys = new HashSet<>();
        for (Object o : (Collection<?>) legacy) {
            keys.add((String) o);
        }
        return keys;
    }
}
