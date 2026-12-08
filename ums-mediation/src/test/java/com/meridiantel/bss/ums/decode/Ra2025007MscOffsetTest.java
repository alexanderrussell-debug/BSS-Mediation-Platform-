package com.meridiantel.bss.ums.decode;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.text.SimpleDateFormat;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.TimeZone;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.meridiantel.bss.ums.RegressionTests;
import com.meridiantel.bss.ums.TestDirs;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.tools.SampleCdrGenerator;

/**
 * RA-2025-007 (decoder side): Makassar call times on itemised bills are one hour off.
 * <p>
 * Root cause: {@code BerTlvReader.decodeTimestamp} drops the 3GPP TimeStamp UTC offset
 * (deliberately, see UMS-77) and {@code MscBerDecoder} parses the local time in the stream zone.
 * MSC_ID is configured as Asia/Jakarta (+0700) but also carries the Makassar switch MSC-ID-MKS01,
 * whose records say {@code +0800}; they are decoded one hour late. This is independent of the
 * {@code DateUtil} formatter-cache bleed covered by {@code Ra2025007TimezoneBleedTest}: that test
 * can pass after a formatter fix while this one still fails.
 * <p>
 * Expected instant is computed from each record's own BER answer time and offset, so the test does
 * not depend on the generator's clock. Fails until the decoder honours the record offset.
 */
@Tag(RegressionTests.TAG)
@Tag(RegressionTests.KNOWN_DEFECT_TAG)
public class Ra2025007MscOffsetTest {

    private File dataDir;

    @BeforeEach
    public void setUp() throws Exception {
        dataDir = new File(System.getProperty("java.io.tmpdir"), "ums-ra2025007-msc-" + System.nanoTime());
        dataDir.mkdirs();
        new SampleCdrGenerator(dataDir.getPath()).generateAll();
    }

    @AfterEach
    public void tearDown() {
        TestDirs.delete(dataDir);
    }

    @Test
    public void testAnswerTimeHonoursRecordOffset() throws Exception {
        StreamConfig cfg = new StreamConfig();
        cfg.setName("MSC_ID");
        cfg.setType("MSC_BER");
        cfg.setTimezone("Asia/Jakarta");
        cfg.setCountry("ID");
        File[] files = new File(dataDir, "input/MSC_ID").listFiles();
        Arrays.sort(files);
        List records = new MscBerDecoder().decode(files[0], cfg);

        int makassar = 0;
        StringBuffer wrong = new StringBuffer();
        for (int i = 0; i < records.size(); i++) {
            UsageRecord u = (UsageRecord) records.get(i);
            assertNull(u.getExtra().get("DECODE_ERROR"), "decode error in record " + u.getSourcePosition());
            String bcd = answerTimeWithOffset(u.getRawData());
            assertNotNull(bcd, "answer time tag 0x84 in record " + u.getSourcePosition());
            if (bcd.endsWith("+0800")) makassar++;
            Date expected = utcOf(bcd);
            if (!expected.equals(u.getStartTime())) {
                wrong.append("\n  ").append(u.getServedMsisdn()).append(" answer ").append(bcd)
                        .append(": expected ").append(iso(expected)).append(", decoded ")
                        .append(u.getStartTime() == null ? "null" : iso(u.getStartTime()));
            }
        }
        assertEquals(5, records.size(), "sample data: records on MSC_ID");
        assertEquals(2, makassar, "sample data: Makassar (+0800) records on MSC_ID");
        assertEquals("", wrong.toString(),
                "RA-2025-007: MSC answer time decoded in stream zone, record offset ignored:" + wrong);
    }

    /** "yyMMddHHmmss+hhmm" from the record's 0x84 TimeStamp, read from the raw body. */
    private static String answerTimeWithOffset(String hex) throws Exception {
        byte[] body = new byte[hex.length() / 2];
        for (int i = 0; i < body.length; i++) {
            body[i] = (byte) Integer.parseInt(hex.substring(2 * i, 2 * i + 2), 16);
        }
        BerTlvReader r = new BerTlvReader(new ByteArrayInputStream(body));
        while (true) {
            int tag = r.readTag();
            if (tag < 0) return null;
            byte[] v = r.readValue(r.readLength());
            if (tag == 0x84 && v.length == 9) {
                StringBuffer sb = new StringBuffer();
                for (int i = 0; i < 9; i++) {
                    if (i == 6) {
                        sb.append((char) v[i]);
                        continue;
                    }
                    sb.append((char) ('0' + ((v[i] >> 4) & 0x0F))).append((char) ('0' + (v[i] & 0x0F)));
                }
                return sb.toString();
            }
        }
    }

    private static Date utcOf(String bcd) throws Exception {
        return new SimpleDateFormat("yyMMddHHmmssZ").parse(bcd);
    }

    private static String iso(Date d) {
        SimpleDateFormat f = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss 'UTC'");
        f.setTimeZone(TimeZone.getTimeZone("UTC"));
        return f.format(d);
    }
}
