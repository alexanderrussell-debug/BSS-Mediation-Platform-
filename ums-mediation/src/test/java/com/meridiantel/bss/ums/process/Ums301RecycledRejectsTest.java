package com.meridiantel.bss.ums.process;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.List;
import java.util.Properties;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

import com.meridiantel.bss.ums.RegressionTests;
import com.meridiantel.bss.ums.TestDirs;
import com.meridiantel.bss.ums.audit.AuditLogger;
import com.meridiantel.bss.ums.collect.CollectorFactory;
import com.meridiantel.bss.ums.core.ControlTotals;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.StreamConfigLoader;
import com.meridiantel.bss.ums.decode.DecoderFactory;
import com.meridiantel.bss.ums.engine.StreamProcessor;
import com.meridiantel.bss.ums.reference.RatingZoneTable;
import com.meridiantel.bss.ums.reference.RoamingPartnerTable;
import com.meridiantel.bss.ums.reference.SubscriberCache;
import com.meridiantel.bss.ums.tools.SampleCdrGenerator;

/**
 * UMS-301: recycled R10 rejects do not fully reappear in billing.
 * <p>
 * Scenario (ops runbook): subscriber 6591999999 is activated during the day, so the MSC_SG call
 * is rejected R10 (subscriber not found). After the nightly refdata reload the raw record is
 * copied back into the input directory. The record must then be billed.
 * <p>
 * Root cause: {@code StreamProcessor.processFile} calls {@code DuplicateChecker.isDuplicate}
 * (which registers the key) before {@code RecordEnricher.enrich} rejects the record, so the
 * key of a rejected record is persisted in {@code dedup.ser} and the recycled copy is counted
 * as a duplicate and silently dropped. Fails until dedup keys are only kept for records that
 * were actually distributed.
 * <p>
 * Wired by hand like {@code StreamProcessorIntegrationTest}.
 */
@Tag(RegressionTests.TAG)
public class Ums301RecycledRejectsTest {

    private static final String NEW_SUBSCRIBER = "6591999999";

    private File dataDir;

    @BeforeEach
    public void setUp() throws Exception {
        dataDir = new File(System.getProperty("java.io.tmpdir"), "ums-ums301-" + System.nanoTime());
        dataDir.mkdirs();
        new SampleCdrGenerator(dataDir.getPath()).generateAll();
    }

    @AfterEach
    public void tearDown() {
        TestDirs.delete(dataDir);
    }

    @Test
    public void testRecycledR10RecordIsBilledAfterSubscriberIsLoaded() throws Exception {
        // day 1: subscriber not in the nightly extract yet
        StreamConfig msc = mscSgConfig();
        List day1 = processor(new File("refdata/subscribers.csv")).processStream(msc);
        assertEquals(1, day1.size(), "MSC_SG sample file processed");

        String rejectLine = findReject("R10", NEW_SUBSCRIBER);
        assertNotNull(rejectLine, "precondition: R10 reject for " + NEW_SUBSCRIBER + " in day-1 reject file");
        assertTrue(new File(dataDir, "state/dedup.ser").exists(), "precondition: day-1 dedup state written");

        // nightly: subscriber now in the extract, UMS restarted; only dedup.ser survives
        File subs = new File(dataDir, "subscribers_day2.csv");
        copy(new File("refdata/subscribers.csv"), subs);
        FileWriter w = new FileWriter(subs, true);
        w.write(NEW_SUBSCRIBER + ",SG10099999,POST5G_M,POST,ACTIVE\n");
        w.close();
        resetStateExceptDedup();

        // ops recycles the R10 line back into the input directory
        File in = new File(dataDir, "input/MSC_SG");
        in.mkdirs();
        writeBytes(new File(in, "CDR_MSC_SG01_RECYCLE_R10_0001.ber"), berRecord(rejectRaw(rejectLine)));

        List day2 = processor(subs).processStream(msc);
        assertEquals(1, day2.size(), "recycled file processed");
        ControlTotals ct = (ControlTotals) day2.get(0);

        boolean billed = billingContains(NEW_SUBSCRIBER);
        assertTrue(billed, "UMS-301: recycled R10 record for " + NEW_SUBSCRIBER + " must be written to billing, but control totals were ["
                + ct + "] - the dedup key was registered before enrichment rejected the original record");
        assertEquals(0, ct.duplicates, "UMS-301: recycled record counted as duplicate");
        assertEquals(1, ct.written);
    }

    // ------------------------------------------------------------------ wiring

    private StreamProcessor processor(File subscribersFile) throws Exception {
        SubscriberCache subs = new SubscriberCache();
        subs.setFile(subscribersFile.getPath());
        subs.load();
        RatingZoneTable zones = new RatingZoneTable();
        zones.setFile("refdata/rating_zones.csv");
        zones.load();
        RoamingPartnerTable plmns = new RoamingPartnerTable();
        plmns.setFile("refdata/roaming_partners.csv");
        plmns.load();

        RecordEnricher enricher = new RecordEnricher();
        enricher.setSubscriberCache(subs);
        enricher.setRatingZoneTable(zones);
        enricher.setRoamingPartnerTable(plmns);

        RecordFilter filter = new RecordFilter();
        filter.setTestMsisdns("6590000001,6590000002");

        DuplicateChecker dedup = new DuplicateChecker();
        dedup.setStateFile(dataDir + "/state/dedup.ser");
        dedup.load();
        PartialCdrAggregator agg = new PartialCdrAggregator();
        agg.setStateFile(dataDir + "/state/pending.ser");
        agg.load();
        AuditLogger audit = new AuditLogger();
        audit.setAuditDir(dataDir + "/audit");

        StreamProcessor p = new StreamProcessor();
        p.setDataDir(dataDir.getPath());
        p.setArchiveEnabled(false);
        p.setCollectorFactory(new CollectorFactory());
        p.setDecoderFactory(new DecoderFactory());
        p.setValidator(new RecordValidator());
        p.setNormalizer(new RecordNormalizer());
        p.setDuplicateChecker(dedup);
        p.setAggregator(agg);
        p.setEnricher(enricher);
        p.setFilter(filter);
        p.setFraudRule(new FraudRule());
        p.setAuditLogger(audit);
        return p;
    }

    private StreamConfig mscSgConfig() {
        Properties p = new Properties();
        p.setProperty("ums.streams", "MSC_SG");
        p.setProperty("stream.MSC_SG.type", "MSC_BER");
        p.setProperty("stream.MSC_SG.filePattern", "CDR_MSC.*\\.ber");
        p.setProperty("stream.MSC_SG.timezone", "Asia/Singapore");
        p.setProperty("stream.MSC_SG.country", "SG");
        StreamConfigLoader loader = new StreamConfigLoader();
        loader.setProperties(p);
        loader.setDataDir(dataDir.getPath());
        return (StreamConfig) loader.load().get(0);
    }

    // ------------------------------------------------------------------ helpers

    private void resetStateExceptDedup() {
        File[] state = new File(dataDir, "state").listFiles();
        for (int i = 0; state != null && i < state.length; i++) {
            if (!"dedup.ser".equals(state[i].getName())) {
                TestDirs.delete(state[i]);
            }
        }
        TestDirs.delete(new File(dataDir, "output"));
        TestDirs.delete(new File(dataDir, "work"));
        TestDirs.delete(new File(dataDir, "audit"));
    }

    /** RejectWriter line: code|message|stream|file|pos|raw */
    private String findReject(String code, String msisdn) throws IOException {
        File[] files = new File(dataDir, "output/reject").listFiles();
        for (int i = 0; files != null && i < files.length; i++) {
            BufferedReader r = new BufferedReader(new InputStreamReader(new FileInputStream(files[i]), "ISO-8859-1"));
            try {
                String line;
                while ((line = r.readLine()) != null) {
                    if (line.startsWith(code + "|") && line.indexOf(msisdn) >= 0) {
                        return line;
                    }
                }
            } finally {
                r.close();
            }
        }
        return null;
    }

    private static String rejectRaw(String rejectLine) {
        return rejectLine.substring(rejectLine.lastIndexOf('|') + 1);
    }

    /** MscBerDecoder keeps the record body (inside the 0xA0 wrapper) as hex in rawData. */
    private static byte[] berRecord(String hexBody) {
        byte[] body = new byte[hexBody.length() / 2];
        for (int i = 0; i < body.length; i++) {
            body[i] = (byte) Integer.parseInt(hexBody.substring(2 * i, 2 * i + 2), 16);
        }
        ByteArrayOutputStream o = new ByteArrayOutputStream();
        o.write(0xA0);
        if (body.length < 128) {
            o.write(body.length);
        } else if (body.length < 256) {
            o.write(0x81);
            o.write(body.length);
        } else {
            o.write(0x82);
            o.write(body.length >> 8);
            o.write(body.length & 0xFF);
        }
        o.write(body, 0, body.length);
        return o.toByteArray();
    }

    /** UDR D record: 'D' type(3) account(12) msisdn(15) ... */
    private boolean billingContains(String msisdn) throws IOException {
        File[] files = new File(dataDir, "output/billing").listFiles();
        for (int i = 0; files != null && i < files.length; i++) {
            if (!files[i].getName().endsWith(".dat")) continue;
            BufferedReader r = new BufferedReader(new FileReader(files[i]));
            try {
                String line;
                while ((line = r.readLine()) != null) {
                    if (line.startsWith("D") && line.length() >= 31 && line.substring(16, 31).trim().equals(msisdn)) {
                        return true;
                    }
                }
            } finally {
                r.close();
            }
        }
        return false;
    }

    private static void copy(File from, File to) throws IOException {
        FileInputStream in = new FileInputStream(from);
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        byte[] buf = new byte[8192];
        int n;
        while ((n = in.read(buf)) > 0) {
            b.write(buf, 0, n);
        }
        in.close();
        writeBytes(to, b.toByteArray());
    }

    private static void writeBytes(File f, byte[] data) throws IOException {
        FileOutputStream o = new FileOutputStream(f);
        o.write(data);
        o.close();
    }
}
