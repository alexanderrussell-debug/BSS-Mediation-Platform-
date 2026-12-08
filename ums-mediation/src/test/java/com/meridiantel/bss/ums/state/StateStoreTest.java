package com.meridiantel.bss.ums.state;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.FileOutputStream;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.meridiantel.bss.ums.TestDirs;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.process.DuplicateChecker;
import com.meridiantel.bss.ums.process.PartialCdrAggregator;

/**
 * UMS-412: versioned state files and the one-off migration of the Java-serialized files.
 * {@code src/test/resources/legacy-state/*.ser} were written by UMS 5.2.1 on JRE 8 (golden-master
 * capture run: gen-samples + run-once of all four streams).
 */
public class StateStoreTest {

    private File dir;

    @BeforeEach
    public void setUp() {
        dir = new File("target/state-store-test-" + System.nanoTime());
        dir.mkdirs();
    }

    @AfterEach
    public void tearDown() {
        TestDirs.delete(dir);
    }

    @Test
    public void testLegacyDedupSerIsMigratedInPlace() throws Exception {
        File f = legacy("dedup.ser");
        byte[] original = Files.readAllBytes(f.toPath());
        Set<String> legacyKeys = new DedupStateCodec().fromLegacy(readJavaSerialized(f));
        assertEquals(35, legacyKeys.size(), "fixture");

        DuplicateChecker d = new DuplicateChecker();
        d.setStateFile(f.getPath());
        d.load();
        assertEquals(legacyKeys, new StateStore<>(f.getPath(), new DedupStateCodec()).load(), "every 5.2.1 dedup key survives");

        assertTrue(new String(Files.readAllBytes(f.toPath()), "ISO-8859-1").startsWith("UMSSTATE"), "rewritten in the new format");
        assertArrayEquals(original, Files.readAllBytes(new File(f.getPath() + ".legacy").toPath()), "original kept");

        DuplicateChecker again = new DuplicateChecker();
        again.setStateFile(f.getPath());
        again.load();
        assertEquals(35, again.size(), "new format reloads");
    }

    @Test
    public void testLegacyPendingSerIsMigratedWithoutLosingPartials() throws Exception {
        File f = legacy("pending.ser");
        Map<String, List<UsageRecord>> legacy = new PendingStateCodec().fromLegacy(readJavaSerialized(f));
        assertFalse(legacy.isEmpty(), "fixture has pending sessions");

        PartialCdrAggregator a = new PartialCdrAggregator();
        a.setStateFile(f.getPath());
        a.load();
        assertEquals(legacy.size(), a.pendingSessions());

        Map<String, List<UsageRecord>> migrated = new StateStore<>(f.getPath(), new PendingStateCodec()).load();
        assertEquals(legacy.keySet(), migrated.keySet());
        for (String k : legacy.keySet()) {
            assertEquals(legacy.get(k).size(), migrated.get(k).size(), k);
            for (int i = 0; i < legacy.get(k).size(); i++) {
                assertEquals(UsageRecordCodec.toFields(legacy.get(k).get(i)), UsageRecordCodec.toFields(migrated.get(k).get(i)), k);
            }
        }
    }

    @Test
    public void testMigratedPendingSessionCompletesWithFullVolume() throws Exception {
        File f = legacy("pending.ser");
        PartialCdrAggregator a = new PartialCdrAggregator();
        a.setStateFile(f.getPath());
        a.load();
        Map<String, List<UsageRecord>> pending = new StateStore<>(f.getPath(), new PendingStateCodec()).load();
        Map.Entry<String, List<UsageRecord>> session = pending.entrySet().iterator().next();
        UsageRecord held = session.getValue().get(0);
        long heldVolume = 0;
        int maxSeq = 0;
        for (UsageRecord p : session.getValue()) {
            heldVolume += p.getVolumeBytes();
            maxSeq = Math.max(maxSeq, p.getPartialSeq());
        }

        UsageRecord fin = new UsageRecord();
        fin.setSourceStream(held.getSourceStream());
        fin.setRecordType(held.getRecordType());
        fin.setChargingId(held.getChargingId());
        fin.setPartialSeq(maxSeq + 1);
        fin.setPartialFinal(true);
        fin.setVolumeBytes(1000);
        fin.setStartTime(new Date());
        UsageRecord out = a.add(fin);
        assertEquals(session.getValue().size() + 1, out.getPartialCount());
        assertEquals(heldVolume + 1000, out.getVolumeBytes());
        assertEquals(held.getStartTime(), out.getStartTime());
    }

    @Test
    public void testRoundTripKeepsEveryField() throws Exception {
        UsageRecord u = new UsageRecord();
        u.setSourceStream("PGW_SG");
        u.setSourceFile("PGW_1.csv");
        u.setSourcePosition(7);
        u.setRawData("a,b,\u00e9");
        u.setRecordType("DAT");
        u.setServedMsisdn("6591000007");
        u.setServedInternational(true);
        u.setServedImsi("525011234567890");
        u.setOtherParty("internet");
        u.setOtherInternational(true);
        u.setStartTime(new Date(1749952800000L));
        u.setDurationSec(3600);
        u.setVolumeBytes(3L * 1024 * 1024 * 1024);
        u.setNodeId("PGW01");
        u.setServingMccMnc("52501");
        u.setCauseCode(17);
        u.setChargingId("10002");
        u.setPartialSeq(2);
        u.setPartialFinal(false);
        u.setPartialCount(3);
        u.setApn("internet");
        u.setRatType("EUTRAN");
        u.setSmsStatus("D");
        u.setSmsSegments(2);
        u.setAccountNo("SG1");
        u.setRatePlan("POST5G_M");
        u.setPaymentType("POST");
        u.setZone("HOME");
        u.setTariffBand("PEAK");
        u.setRoaming(true);
        u.setRoamingPartner("MYSMX");
        u.getExtra().put("SEQ", "42");
        Map<String, List<UsageRecord>> pending = new HashMap<>();
        List<UsageRecord> parts = new ArrayList<>();
        parts.add(u);
        parts.add(new UsageRecord());
        pending.put("PGW_SG|10002", parts);

        StateStore<Map<String, List<UsageRecord>>> s = new StateStore<>(dir + "/pending.ser", new PendingStateCodec());
        s.save(pending);
        Map<String, List<UsageRecord>> back = s.load();
        assertEquals(UsageRecordCodec.toFields(u), UsageRecordCodec.toFields(back.get("PGW_SG|10002").get(0)));
        assertEquals(UsageRecordCodec.toFields(new UsageRecord()), UsageRecordCodec.toFields(back.get("PGW_SG|10002").get(1)));
    }

    @Test
    public void testMissingFileIsEmptyState() throws Exception {
        assertNull(new StateStore<>(dir + "/none.ser", new DedupStateCodec()).load());
    }

    @Test
    public void testCorruptTruncatedWrongKindAndNewerVersionFailLoudly() throws Exception {
        Set<String> keys = new HashSet<>();
        keys.add("VOC|6591000001|1|60|MSC01");
        StateStore<Set<String>> s = new StateStore<>(dir + "/dedup.ser", new DedupStateCodec());
        s.save(keys);
        byte[] good = Files.readAllBytes(s.getFile().toPath());

        byte[] flipped = good.clone();
        flipped[flipped.length - 12] ^= 1;
        Files.write(s.getFile().toPath(), flipped);
        assertThrows(IOException.class, s::load, "checksum");

        Files.write(s.getFile().toPath(), java.util.Arrays.copyOf(good, good.length - 3));
        assertThrows(IOException.class, s::load, "truncated");

        byte[] newer = good.clone();
        newer[StateStore.MAGIC.length] = (byte) (StateStore.VERSION + 1);
        Files.write(s.getFile().toPath(), newer);
        IOException e = assertThrows(IOException.class, s::load);
        assertTrue(e.getMessage().contains("newer UMS"), e.getMessage());

        Files.write(s.getFile().toPath(), good);
        assertThrows(IOException.class, () -> new StateStore<>(s.getFile().getPath(), new PendingStateCodec()).load(), "kind");

        DuplicateChecker d = new DuplicateChecker();
        d.setStateFile(s.getFile().getPath());
        Files.write(s.getFile().toPath(), flipped);
        assertThrows(IOException.class, d::load, "corrupt state stops startup instead of starting empty");
    }

    @Test
    public void testLegacyFileWithUnexpectedClassesIsRefused() throws Exception {
        File f = new File(dir, "dedup.ser");
        try (ObjectOutputStream out = new ObjectOutputStream(new FileOutputStream(f))) {
            HashSet<Object> evil = new HashSet<>();
            evil.add(new java.util.concurrent.atomic.AtomicLong(1));
            out.writeObject(evil);
        }
        assertThrows(IOException.class, () -> new StateStore<>(f.getPath(), new DedupStateCodec()).load());
    }

    private File legacy(String name) throws IOException {
        File f = new File(dir, name);
        Files.copy(new File("src/test/resources/legacy-state/" + name).toPath(), f.toPath(), StandardCopyOption.REPLACE_EXISTING);
        return f;
    }

    private static Object readJavaSerialized(File f) throws Exception {
        try (java.io.ObjectInputStream in = new java.io.ObjectInputStream(new java.io.FileInputStream(f))) {
            return in.readObject();
        }
    }
}
