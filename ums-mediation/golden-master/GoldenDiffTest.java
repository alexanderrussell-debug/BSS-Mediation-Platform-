import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.meridiantel.bss.ums.TestDirs;

/** Unit tests for the golden-master comparator itself (runs in the normal build). */
public class GoldenDiffTest {

    private File root;
    private File golden;
    private File actual;

    private static final String UDR_D = "D" + pad("DAT", 3) + pad("SG10000007", 12) + pad("6591000007", 15)
            + pad("internet", 20) + "20250614100000" + "00003600" + "%s" + pad("HOME", 12) + "N" + pad("", 12)
            + pad("PEAK", 7) + pad("POST5G_M", 10) + pad("PGW_SG-3", 24);

    @BeforeEach
    public void setUp() throws Exception {
        root = new File("target/golden-diff-test-" + System.nanoTime());
        golden = new File(root, "golden");
        actual = new File(root, "actual");
        writeTree(golden, "20250615100000", "20250615", "0002457600", "12");
        write(new File(golden, "input/PGW_SG/PGW_SG01_20250615100000_0001.csv"),
                "RECORD_TYPE,CHARGING_ID,SEQ\nPGW,10001,1\nPGW,10002,1\nPGW,10002,2\n");
    }

    @AfterEach
    public void tearDown() {
        TestDirs.delete(root);
    }

    private void writeTree(File dir, String ts, String day, String volumeKb, String elapsedMs) throws IOException {
        write(new File(dir, "output/billing/UDR_PGW_SG_" + ts + "_1.dat"),
                "H00000001" + ts + pad("PGW_SG", 10) + "UDR02\n" + String.format(UDR_D, volumeKb) + "\n"
                        + "T" + "000000001" + "000000003600" + "0000" + volumeKb + "0000012345\n");
        write(new File(dir, "output/dwh/DWH_PGW_SG_" + ts + "_1.csv"),
                "RECORD_TYPE,MSISDN,VOLUME_BYTES,SOURCE_STREAM,SOURCE_FILE,SOURCE_POS\n"
                        + "DAT,6591000007,2516582400,PGW_SG,PGW_SG01_20250615100000_0001.csv,3\n"
                        + "DAT,6591000008,1000,PGW_SG,PGW_SG01_20250615100000_0001.csv,1\n");
        write(new File(dir, "output/reject/REJ_PGW_SG_" + ts + "_1.txt"),
                "R10|Unknown subscriber 6591999999|PGW_SG|/opt/ums/data/input/PGW_SG/PGW_SG01_20250615100000_0001.csv|2|PGW|a|b\n");
        write(new File(dir, "audit/control_totals_" + day + ".csv"),
                "STREAM,FILE,INPUT,WRITTEN,ELAPSED_MS,BALANCED\nPGW_SG,PGW_SG01_20250615100000_0001.csv,3,2," + elapsedMs + ",Y\n");
    }

    @Test
    public void testOnlyRunTimestampsAndPathsAreNormalised() throws Exception {
        writeTree(actual, "20261208134501", "20261208", "0002457600", "987");
        GoldenDiff.Result r = GoldenDiff.compare(golden, actual);
        assertTrue(r.identical(), r.diffs.toString());
        assertEquals(4, r.files);
    }

    @Test
    public void testFieldMismatchIsReportedWithRecordIdentifiers() throws Exception {
        writeTree(actual, "20250615100000", "20250615", "4293188608", "12");
        GoldenDiff.Result r = GoldenDiff.compare(golden, actual);
        assertEquals(2, r.fieldMismatches, r.diffs.toString()); // D VOLUME_KB + trailer VOLUME_KB
        String d = r.diffs.get(0);
        assertTrue(d.contains("output/billing/UDR_PGW_SG_1.dat D PGW_SG-3"), d);
        assertTrue(d.contains("msisdn=6591000007"), d);
        assertTrue(d.contains("chargingId=10002 seq=2"), d);
        assertTrue(d.contains("VOLUME_KB: golden='0002457600' actual='4293188608'"), d);
    }

    @Test
    public void testMissingExtraRecordsAndFiles() throws Exception {
        writeTree(actual, "20250615100000", "20250615", "0002457600", "12");
        write(new File(actual, "output/dwh/DWH_PGW_SG_20250615100000_1.csv"),
                "RECORD_TYPE,MSISDN,VOLUME_BYTES,SOURCE_STREAM,SOURCE_FILE,SOURCE_POS\n"
                        + "DAT,6591000007,2516582400,PGW_SG,PGW_SG01_20250615100000_0001.csv,3\n"
                        + "DAT,6591000009,5,PGW_SG,PGW_SG01_20250615100000_0001.csv,4\n");
        new File(actual, "output/reject/REJ_PGW_SG_20250615100000_1.txt").delete();
        write(new File(actual, "output/ocs/OCS_PGW_SG_20250615100000_1.txt"), "6591000007|DAT|20250614020000|3600|1|HOME\n");
        GoldenDiff.Result r = GoldenDiff.compare(golden, actual);
        assertEquals(1, r.missingRecords, r.diffs.toString());
        assertEquals(1, r.extraRecords);
        assertEquals(1, r.missingFiles);
        assertEquals(1, r.extraFiles);
        assertEquals(0, r.fieldMismatches);
    }

    @Test
    public void testStructuralChangesAreReported() throws Exception {
        writeTree(actual, "20250615100000", "20250615", "0002457600", "12");
        String ts = "20250615100000";
        write(new File(actual, "output/billing/UDR_PGW_SG_" + ts + "_1.dat"),
                "H00000001" + ts + pad("PGW_SG", 10) + "UDR02\n"
                        + "T" + "000000001" + "000000003600" + "0000" + "0002457600" + "0000012345\n"
                        + String.format(UDR_D, "0002457600") + "\n");
        write(new File(actual, "output/dwh/DWH_PGW_SG_" + ts + "_1.csv"),
                "RECORD_TYPE,MSISDN,VOLUME_BYTES,SOURCE_STREAM,SOURCE_FILE,SOURCE_POS\n"
                        + "DAT,6591000007,2516582400,PGW_SG,PGW_SG01_20250615100000_0001.csv,3\n"
                        + "RECORD_TYPE,MSISDN,VOLUME_BYTES,SOURCE_STREAM,SOURCE_FILE,SOURCE_POS\n"
                        + "DAT,6591000008,1000,PGW_SG,PGW_SG01_20250615100000_0001.csv,1\n");
        write(new File(actual, "audit/control_totals_20250616.csv"), "");
        GoldenDiff.Result r = GoldenDiff.compare(golden, actual);
        String d = r.diffs.toString();
        assertTrue(d.contains("UDR_PGW_SG_1.dat T _POSITION: golden='last' actual='line 2'"), d);
        assertTrue(d.contains("files COUNT: golden='1' actual='2'"), d);
        assertEquals(1, r.extraRecords, d); // repeated DWH header row
        assertEquals(2, r.fieldMismatches, d);
    }

    @Test
    public void testCommandRunnerIsPluggable() throws Exception {
        File out = new File(root, "runner-out");
        File script = new File(root, "runner.sh");
        write(script, "mkdir -p \"$2/output\" && cp -r \"$1\" \"$2/output/copied\"\n");
        new GoldenDiff.CommandRunner("sh " + script.getAbsolutePath()).run(new File(golden, "input"), out);
        assertTrue(new File(out, "output/copied/PGW_SG/PGW_SG01_20250615100000_0001.csv").isFile());
    }

    private static String pad(String s, int n) {
        StringBuilder b = new StringBuilder(s);
        while (b.length() < n) b.append(' ');
        return b.toString();
    }

    private static void write(File f, String s) throws IOException {
        f.getParentFile().mkdirs();
        FileOutputStream o = new FileOutputStream(f);
        o.write(s.getBytes("ISO-8859-1"));
        o.close();
    }
}
