package com.meridiantel.bss.ums.process;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

import com.meridiantel.bss.ums.RegressionTests;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.decode.PgwCsvDecoder;
import com.meridiantel.bss.ums.tools.SampleCdrGenerator;
import com.meridiantel.bss.ums.TestDirs;

/**
 * RA-2024-031: billed data volume below PGW counters on heavy sessions.
 * <p>
 * Root cause: {@code PartialCdrAggregator.add} sums partial volumes into an {@code int}, which
 * overflows past {@link Integer#MAX_VALUE} (~2 GB). Charging id 10002 from the sample generator
 * has three partials totalling 2400 MB. Fails until the aggregator sums into a {@code long}.
 */
@Tag(RegressionTests.TAG)
public class Ra2024031VolumeOverflowTest {

    private static final long MB = 1024L * 1024L;

    private File dataDir;

    @BeforeEach
    public void setUp() throws Exception {
        dataDir = new File(System.getProperty("java.io.tmpdir"), "ums-ra2024031-" + System.nanoTime());
        dataDir.mkdirs();
        new SampleCdrGenerator(dataDir.getPath()).generateAll();
    }

    @AfterEach
    public void tearDown() {
        TestDirs.delete(dataDir);
    }

    @Test
    public void testStitchedVolumeOfChargingId10002IsTheTrueSum() throws Exception {
        List partials = decodePartials("10002");
        assertEquals(3, partials.size(), "charging id 10002 partials in sample PGW file");

        long expected = 0;
        for (int i = 0; i < partials.size(); i++) {
            expected += ((UsageRecord) partials.get(i)).getVolumeBytes();
        }
        assertEquals(2400L * MB, expected, "sample data: 10002 totals 2400 MB");

        PartialCdrAggregator agg = new PartialCdrAggregator();
        UsageRecord session = null;
        for (int i = 0; i < partials.size(); i++) {
            UsageRecord p = (UsageRecord) partials.get(i);
            session = agg.add(p);
            if (i < partials.size() - 1) {
                assertNull(session, "partial " + p.getPartialSeq() + " must be held");
            }
        }
        assertNotNull(session, "final partial must release the session");
        assertEquals(3, session.getPartialCount());
        assertEquals(expected, session.getVolumeBytes(), "RA-2024-031: stitched volumeBytes for charging id 10002 (int overflow in PartialCdrAggregator)");
    }

    private List decodePartials(String chargingId) throws Exception {
        StreamConfig cfg = new StreamConfig();
        cfg.setName("PGW_SG");
        cfg.setType("PGW_CSV");
        cfg.setTimezone("Asia/Singapore");
        cfg.setCountry("SG");
        File[] files = new File(dataDir, "input/PGW_SG").listFiles();
        java.util.Arrays.sort(files);
        List result = new ArrayList();
        List records = new PgwCsvDecoder().decode(files[0], cfg);
        for (int i = 0; i < records.size(); i++) {
            UsageRecord u = (UsageRecord) records.get(i);
            if (chargingId.equals(u.getChargingId()) && u.getExtra().get("DECODE_ERROR") == null) {
                result.add(u);
            }
        }
        return result;
    }
}
