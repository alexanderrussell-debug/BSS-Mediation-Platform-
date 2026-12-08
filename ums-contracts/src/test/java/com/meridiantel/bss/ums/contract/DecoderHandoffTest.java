package com.meridiantel.bss.ums.contract;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.meridiantel.bss.ums.core.StreamConfig;

public class DecoderHandoffTest {

    @TempDir
    Path tmp;

    @Test
    public void writeThenReadIsTheSameHandoff() throws Exception {
        File inbox = tmp.resolve("inbox").toFile();
        inbox.mkdirs();
        File raw = tmp.resolve("SMSC_SGSMSC01_20250614_0001.txt").toFile();
        Files.write(raw.toPath(), new byte[] {'a', '|', (byte) 0xE9});
        StreamConfig cfg = new StreamConfig();
        cfg.setName("SMSC_SG");
        cfg.setType("SMSC_PIPE");
        cfg.setTimezone("Asia/Singapore");
        cfg.setCountry("SG");

        DecoderHandoff.write(inbox, "h-42", cfg, raw);
        File[] pending = DecoderHandoff.pending(inbox);
        assertEquals(1, pending.length);
        DecoderHandoff h = DecoderHandoff.read(pending[0]);
        assertEquals("h-42", h.handoffId());
        assertEquals("SMSC_SG", h.stream().getName());
        assertEquals("SMSC_PIPE", h.stream().getType());
        assertEquals("Asia/Singapore", h.stream().getTimezone());
        assertEquals("SG", h.stream().getCountry());
        assertEquals(raw.getName(), h.file().getName());
        assertArrayEquals(Files.readAllBytes(raw.toPath()), Files.readAllBytes(h.file().toPath()));

        DecoderHandoff.delete(h.dir());
        assertFalse(h.dir().exists());
        assertEquals(0, DecoderHandoff.pending(inbox).length);
    }

    @Test
    public void incompleteHandoffsAreNotPending() throws IOException {
        File inbox = tmp.toFile();
        new File(inbox, ".h-1.tmp").mkdirs();
        assertEquals(0, DecoderHandoff.pending(inbox).length);
        File bad = new File(inbox, "h-2");
        bad.mkdirs();
        Files.writeString(new File(bad, DecoderHandoff.DESCRIPTOR).toPath(), "version=1\nstream=S\ntype=T\nfile=../x\n");
        assertThrows(IOException.class, () -> DecoderHandoff.read(bad));
    }
}
