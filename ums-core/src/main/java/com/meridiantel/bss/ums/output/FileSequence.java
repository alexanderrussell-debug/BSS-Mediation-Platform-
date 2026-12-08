package com.meridiantel.bss.ums.output;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;

/**
 * Per-stream file sequence numbers persisted in {@code <stateDir>/seq_<stream>.txt} (ISO-8859-1).
 * BillCore checks file sequence numbers per stream for gaps.
 */
public final class FileSequence {

    private FileSequence() {
    }

    public static synchronized long nextSeq(String stateDir, String stream) throws IOException {
        File f = new File(stateDir, "seq_" + stream + ".txt");
        File parent = f.getParentFile();
        if (parent != null) {
            parent.mkdirs();
        }
        long seq = 0;
        if (f.exists()) {
            try (BufferedReader r = new BufferedReader(
                    new InputStreamReader(new FileInputStream(f), StandardCharsets.ISO_8859_1))) {
                String s = r.readLine();
                if (s != null && !s.trim().isEmpty()) {
                    seq = Long.parseLong(s.trim());
                }
            }
        }
        seq++;
        try (Writer w = new OutputStreamWriter(new FileOutputStream(f), StandardCharsets.ISO_8859_1)) {
            w.write(String.valueOf(seq));
        }
        return seq;
    }
}
