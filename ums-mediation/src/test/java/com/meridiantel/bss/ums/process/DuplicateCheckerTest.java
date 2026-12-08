package com.meridiantel.bss.ums.process;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Date;

import org.junit.jupiter.api.Test;

import com.meridiantel.bss.ums.core.UsageRecord;

public class DuplicateCheckerTest {

    private UsageRecord voice() {
        UsageRecord u = new UsageRecord();
        u.setRecordType("VOC");
        u.setServedMsisdn("6591000001");
        u.setStartTime(new Date(1749952800000L));
        u.setDurationSec(60);
        u.setNodeId("MSC01");
        return u;
    }

    @Test
    public void testIsDuplicateDoesNotRegister() {
        DuplicateChecker d = new DuplicateChecker();
        assertFalse(d.isDuplicate(voice()));
        assertFalse(d.isDuplicate(voice()), "check alone must not register the key (UMS-301)");
        assertEquals(0, d.size());
    }

    @Test
    public void testMarkProcessedRegistersOnce() {
        DuplicateChecker d = new DuplicateChecker();
        assertTrue(d.markProcessed(voice()));
        assertTrue(d.isDuplicate(voice()));
        assertFalse(d.markProcessed(voice()), "second registration reports a duplicate");
        assertEquals(1, d.size());
    }
}
