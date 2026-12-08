package com.meridiantel.bss.ums.svc.dedup.stage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.Date;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.meridiantel.bss.ums.core.UmsConstants;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.svc.dedup.DedupProperties;
import com.meridiantel.bss.ums.svc.dedup.stage.FileCoordinator.Progress;
import com.meridiantel.bss.ums.svc.dedup.stage.FileCoordinator.Status;
import com.meridiantel.bss.ums.svc.dedup.stage.FileCoordinator.Step;

/** Commit, crash recovery from the journal, rollback of abandoned files, replays. */
public class StageStateTest {

    @TempDir
    Path dir;

    DedupProperties props(int journal) {
        return new DedupProperties(dir.toString(), Duration.ofSeconds(5), journal, Duration.ofMillis(100), 1, (short) 1);
    }

    static UsageRecord partial(int seq, boolean fin) {
        UsageRecord u = new UsageRecord();
        u.setSourceStream("PGW_SG");
        u.setSourceFile("P" + seq);
        u.setRecordType(UmsConstants.RT_DATA);
        u.setServedMsisdn("6591000000");
        u.setChargingId("10002");
        u.setPartialSeq(seq);
        u.setPartialFinal(fin);
        u.setVolumeBytes(1258291200L);
        u.setStartTime(new Date(1749900000000L + seq));
        return u;
    }

    /** one record file, marked if it passes */
    static Progress runFile(FileCoordinator c, String fileId, UsageRecord u) {
        Step s = c.onRecord(fileId, 0, 1, u, 0);
        Progress open = s.out().get(0);
        assertEquals(Status.OPEN, open.status());
        List<Integer> marks = open.results().get(0).outcome().name().equals("PASS") ? List.of(0) : List.of();
        Step done = c.onMarks(fileId, 0, marks, 0);
        assertEquals(Set.of(fileId), done.finished());
        return done.out().get(0);
    }

    @Test
    public void committedFilesSurviveACrashBetweenJournalAndStateFiles() throws Exception {
        StageState s = new StageState(props(64));
        FileCoordinator c = new FileCoordinator(s, props(64));
        assertEquals(Status.COMMITTED, runFile(c, "f1", partial(1, false)).status());
        Path pending = dir.resolve("pending.ser"), dedup = dir.resolve("dedup.ser");
        Files.copy(pending, dir.resolve("pending.old"));
        Files.copy(dedup, dir.resolve("dedup.old"));
        assertEquals(Status.COMMITTED, runFile(c, "f2", partial(2, false)).status());
        assertEquals(2, s.pendingSessions() + s.dedupKeys() - 1);

        // crash after dedup-journal.ser, before dedup.ser / pending.ser of f2
        Files.copy(dir.resolve("pending.old"), pending, StandardCopyOption.REPLACE_EXISTING);
        Files.copy(dir.resolve("dedup.old"), dedup, StandardCopyOption.REPLACE_EXISTING);
        StageState restarted = new StageState(props(64));
        assertEquals(2, restarted.dedupKeys());
        FileCoordinator c2 = new FileCoordinator(restarted, props(64));
        // the final partial aggregates all three (RA-2024-031: 3.75 GB in a long)
        Step s3 = c2.onRecord("f3", 0, 1, partial(3, true), 0);
        UsageRecord session = s3.out().get(0).results().get(0).record();
        assertEquals(3, session.getPartialCount());
        assertEquals(3L * 1258291200L, session.getVolumeBytes());

        // a redelivered record of a committed file is ignored, its offsets released
        Step replay = new FileCoordinator(restarted, props(64)).onRecord("f1", 0, 1, partial(1, false), 0);
        assertTrue(replay.out().isEmpty());
        assertEquals(Set.of("f1"), replay.finished());
        assertTrue(new File(dir.toFile(), "dedup-journal.ser").exists());
    }

    @Test
    public void abandonedFileIsRolledBackAndFailed() throws Exception {
        StageState s = new StageState(props(64));
        FileCoordinator c = new FileCoordinator(s, props(64));
        c.onRecord("f1", 0, 1, partial(1, false), 1000);
        assertEquals(1, s.pendingSessions());
        assertTrue(c.tick(2000).out().isEmpty());
        Step t = c.tick(7000);
        assertEquals(Status.FAILED, t.out().get(0).status());
        assertEquals(0, s.pendingSessions());
        assertEquals(0, s.dedupKeys());
        // late marks get the FAILED answer again
        assertEquals(Status.FAILED, c.onMarks("f1", 0, List.of(), 8000).out().get(0).status());
        assertEquals(Status.COMMITTED, runFile(c, "f2", partial(1, false)).status());
    }

    @Test
    public void filesAreRunOneAtATimeInCompletionOrder() throws Exception {
        StageState s = new StageState(props(64));
        FileCoordinator c = new FileCoordinator(s, props(64));
        assertEquals(1, c.onRecord("a", 0, 1, partial(1, false), 0).out().size());
        assertTrue(c.onRecord("b", 5, 2, partial(2, false), 0).out().isEmpty(), "b incomplete");
        assertTrue(c.onRecord("b", 3, 2, partial(1, false), 0).out().isEmpty(), "b waits for a");
        assertEquals(2, c.backlog());
        Step a = c.onMarks("a", 0, List.of(), 0);
        assertEquals(Status.COMMITTED, a.out().get(0).status());
        Progress b = a.out().get(1);
        assertEquals("b", b.fileId());
        // b's records in recordIndex order; seq 1 is already held by a, so a duplicate
        assertEquals(3, b.results().get(0).recordIndex());
        assertEquals("DUPLICATE", b.results().get(0).outcome().name());
        assertEquals("HELD", b.results().get(1).outcome().name());
        assertTrue(c.onMarks("b", 7, List.of(), 0).out().isEmpty(), "stale segment answered");
    }

    @Test
    public void journalKeepsTheLastEntries() throws Exception {
        StageState s = new StageState(props(2));
        FileCoordinator c = new FileCoordinator(s, props(2));
        for (int i = 1; i <= 3; i++) {
            runFile(c, "f" + i, partial(i, false));
        }
        assertNull(s.journaled("f1"));
        StageState restarted = new StageState(props(2));
        assertEquals(3, restarted.dedupKeys());
        assertTrue(restarted.journaled("f3").committed());
        assertEquals(List.of(), restarted.journaled("f3").marked(), "held partial: nothing to mark");
    }
}
