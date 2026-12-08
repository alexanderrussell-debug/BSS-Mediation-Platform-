import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Field-by-field golden-master comparator for UMS outputs.
 *
 * <p>Compares an "actual" output tree against the committed golden tree. Both trees have the layout
 * produced by {@code bin/ums.sh run-once}: {@code output/{billing,dwh,ocs,fraud,reject}/*} and
 * {@code audit/control_totals_*.csv}. Every file is parsed into records and fields (fixed-width UDR,
 * CSV for DWH/control totals, pipe/semicolon for OCS/reject/fraud) and compared field by field;
 * mismatches are reported with the record identifiers (msisdn, record id, PGW charging id / partial
 * seq, MSC record sequence, SMSC message id).
 *
 * <p>Normalised (and ONLY these): the run timestamp in output file names, the date in the control
 * totals file name, the UDR header creation timestamp, control-totals ELAPSED_MS, and directory
 * components of file-name fields. Record content is never normalised.
 *
 * <p>The implementation under test is pluggable: either pass {@code --actual DIR} with outputs that
 * were produced elsewhere, or {@code --runner SPEC}, where SPEC is a shell command (invoked as
 * {@code SPEC <inputDir> <outputDir>}) or {@code class:fully.qualified.Name} for a class that
 * implements {@link Runner} or simply has a public {@code run(java.io.File, java.io.File)} method.
 *
 * <p>Java 7 syntax on purpose (built with the module's test sources at -source 1.7).
 */
public class GoldenDiff {

    static final String ENC = "ISO-8859-1";

    /** Runs an implementation under test: consume {@code inputDir/<STREAM>/*}, write {@code outputDir/output/**} and {@code outputDir/audit/*}. */
    public interface Runner {
        void run(File inputDir, File outputDir) throws Exception;
    }

    /** Shell-command runner: {@code sh -c 'CMD "$1" "$2"' runner <inputDir> <outputDir>}. */
    public static class CommandRunner implements Runner {
        private final String command;

        public CommandRunner(String command) {
            this.command = command;
        }

        public void run(File inputDir, File outputDir) throws Exception {
            ProcessBuilder pb = new ProcessBuilder("sh", "-c", command + " \"$1\" \"$2\"", "runner",
                    inputDir.getAbsolutePath(), outputDir.getAbsolutePath());
            pb.inheritIO();
            int rc = pb.start().waitFor();
            if (rc != 0) throw new IOException("runner exited with " + rc + ": " + command);
        }
    }

    public static Runner runner(String spec) throws Exception {
        if (!spec.startsWith("class:")) return new CommandRunner(spec);
        final Object o = Class.forName(spec.substring(6)).newInstance();
        if (o instanceof Runner) return (Runner) o;
        final Method m = o.getClass().getMethod("run", File.class, File.class);
        return new Runner() {
            public void run(File in, File out) throws Exception {
                m.invoke(o, in, out);
            }
        };
    }

    // ------------------------------------------------------------------ result

    public static class Result {
        public final List<String> diffs = new ArrayList<String>();
        public int files, records, fields;
        public int fieldMismatches, missingRecords, extraRecords, missingFiles, extraFiles;

        public boolean identical() {
            return diffs.isEmpty();
        }

        public String summary() {
            return files + " files, " + records + " records, " + fields + " fields compared: "
                    + fieldMismatches + " field mismatches, " + missingRecords + " missing records, "
                    + extraRecords + " extra records, " + missingFiles + " missing files, " + extraFiles + " extra files";
        }
    }

    // ------------------------------------------------------------------ model

    static class Rec {
        final String key;
        final Map<String, String> fields = new LinkedHashMap<String, String>();
        String ids = "";

        Rec(String key) {
            this.key = key;
        }
    }

    static class Parsed {
        final Map<String, Rec> recs = new LinkedHashMap<String, Rec>();

        void add(Rec r) {
            String k = r.key;
            int n = 2;
            while (recs.containsKey(k)) k = r.key + "#" + n++;
            recs.put(k, r);
        }
    }

    // fixed-width UDR layout (BillingUdrWriter)
    static final String[] UDR_H = { "FILE_SEQ", "CREATED", "STREAM", "VERSION" };
    static final int[] UDR_H_W = { 8, 14, 10, 5 };
    static final String[] UDR_D = { "RECORD_TYPE", "ACCOUNT_NO", "MSISDN", "OTHER_PARTY", "START_LOCAL", "DURATION",
            "VOLUME_KB", "ZONE", "ROAMING", "PARTNER", "BAND", "RATE_PLAN", "RECORD_ID" };
    static final int[] UDR_D_W = { 3, 12, 15, 20, 14, 8, 10, 12, 1, 12, 7, 10, 24 };
    static final String[] UDR_T = { "COUNT", "DURATION", "VOLUME_KB", "CHECKSUM" };
    static final int[] UDR_T_W = { 9, 12, 14, 10 };

    static final String[] OCS = { "MSISDN", "RECORD_TYPE", "START_UTC", "DURATION", "VOLUME_BYTES", "ZONE" };
    static final String[] FMS = { "MSISDN", "ACCOUNT_NO", "RECORD_TYPE", "OTHER_PARTY", "START_UTC", "DURATION",
            "VOLUME_BYTES", "ZONE", "PARTNER" };
    static final String[] REJ = { "CODE", "MESSAGE", "STREAM", "FILE", "POS", "RAW" };

    static final String RUN_TS = "<run-timestamp>";
    static final Pattern OUT_NAME = Pattern.compile("^(UDR|DWH|OCS|FMS|REJ)_(.+)_(\\d{14})_(\\d+)\\.(\\w+)$");
    static final Pattern CT_NAME = Pattern.compile("^control_totals_\\d{8}\\.csv$");

    // ------------------------------------------------------------------ files

    /** Logical file key -> files. Run timestamps / dates are dropped from names; nothing else. */
    static Map<String, List<File>> scan(File root) {
        Map<String, List<File>> m = new TreeMap<String, List<File>>();
        File out = new File(root, "output");
        File[] cats = out.listFiles();
        if (cats != null) {
            Arrays.sort(cats);
            for (File cat : cats) {
                File[] fs = cat.listFiles();
                if (fs == null) continue;
                Arrays.sort(fs);
                for (File f : fs) {
                    if (f.isFile()) put(m, "output/" + cat.getName() + "/" + normaliseName(f.getName()), f);
                }
            }
        }
        File[] audit = new File(root, "audit").listFiles();
        if (audit != null) {
            Arrays.sort(audit);
            for (File f : audit) {
                if (f.isFile() && CT_NAME.matcher(f.getName()).matches()) put(m, "audit/control_totals.csv", f);
            }
        }
        return m;
    }

    static void put(Map<String, List<File>> m, String k, File f) {
        List<File> l = m.get(k);
        if (l == null) {
            l = new ArrayList<File>();
            m.put(k, l);
        }
        l.add(f);
    }

    static String normaliseName(String name) {
        Matcher mt = OUT_NAME.matcher(name);
        return mt.matches() ? mt.group(1) + "_" + mt.group(2) + "_" + mt.group(4) + "." + mt.group(5) : name;
    }

    /** "UDR_MSC_SG_1.dat" -> "MSC_SG_1" (output set of one input file). */
    static String outputSet(String fileKey) {
        String n = fileKey.substring(fileKey.lastIndexOf('/') + 1);
        int us = n.indexOf('_');
        int dot = n.lastIndexOf('.');
        return us > 0 && dot > us ? n.substring(us + 1, dot) : n;
    }

    static String basename(String s) {
        return s.substring(Math.max(s.lastIndexOf('/'), s.lastIndexOf('\\')) + 1);
    }

    static List<String> lines(List<File> files) throws IOException {
        List<String> l = new ArrayList<String>();
        for (File f : files) {
            BufferedReader r = new BufferedReader(new InputStreamReader(new FileInputStream(f), ENC));
            try {
                String s;
                while ((s = r.readLine()) != null) l.add(s);
            } finally {
                r.close();
            }
        }
        return l;
    }

    // ------------------------------------------------------------------ parsers

    static Parsed parse(String fileKey, List<File> files) throws IOException {
        String n = fileKey.substring(fileKey.lastIndexOf('/') + 1);
        List<String> lines = lines(files);
        if (n.startsWith("UDR_")) return parseUdr(lines);
        if (n.startsWith("DWH_")) return parseCsvWithHeader(lines, new String[] { "SOURCE_STREAM", "SOURCE_POS" }, "-", "SOURCE_FILE");
        if (n.startsWith("OCS_")) return parseDelimited(lines, "|", OCS, new String[] { "MSISDN", "RECORD_TYPE", "START_UTC" });
        if (n.startsWith("FMS_")) return parseDelimited(lines, ";", FMS, new String[] { "MSISDN", "RECORD_TYPE", "START_UTC", "OTHER_PARTY" });
        if (n.startsWith("REJ_")) return parseDelimited(lines, "|", REJ, new String[] { "STREAM", "POS" });
        if (n.startsWith("control_totals")) {
            Parsed p = new Parsed();
            Rec count = new Rec("files");
            count.fields.put("COUNT", String.valueOf(files.size()));
            p.add(count);
            for (File f : files) {
                for (Rec r : parseCsvWithHeader(lines(Arrays.asList(f)), new String[] { "STREAM", "FILE" }, "|", "FILE").recs.values()) {
                    p.add(r);
                }
            }
            return p;
        }
        Parsed p = new Parsed();
        for (int i = 0; i < lines.size(); i++) {
            Rec r = new Rec("line " + (i + 1));
            r.fields.put("LINE", lines.get(i));
            p.add(r);
        }
        return p;
    }

    static Parsed parseUdr(List<String> lines) {
        Parsed p = new Parsed();
        int first = 0, last = lines.size() - 1;
        for (int i = 0; i < lines.size(); i++) {
            String s = lines.get(i);
            char t = s.length() == 0 ? ' ' : s.charAt(0);
            Rec r;
            if (t == 'H') {
                r = fixed(new Rec("H"), s, UDR_H, UDR_H_W);
                r.fields.put("CREATED", RUN_TS);
                r.fields.put("_POSITION", i == first ? "first" : "line " + (i + 1));
            } else if (t == 'T') {
                r = fixed(new Rec("T"), s, UDR_T, UDR_T_W);
                r.fields.put("_POSITION", i == last ? "last" : "line " + (i + 1));
            } else if (t == 'D') {
                r = fixed(new Rec("D"), s, UDR_D, UDR_D_W);
                r = rekey(r, "D " + r.fields.get("RECORD_ID").trim());
            } else {
                r = new Rec("line " + (i + 1));
                r.fields.put("LINE", s);
            }
            p.add(r);
        }
        return p;
    }

    static Rec rekey(Rec r, String key) {
        Rec n = new Rec(key);
        n.fields.putAll(r.fields);
        return n;
    }

    static Rec fixed(Rec r, String s, String[] names, int[] widths) {
        int pos = 1;
        for (int i = 0; i < names.length; i++) {
            int end = Math.min(s.length(), pos + widths[i]);
            r.fields.put(names[i], pos < s.length() ? s.substring(pos, end) : "");
            pos += widths[i];
        }
        r.fields.put("_LENGTH", String.valueOf(s.length()));
        if (s.length() > pos) r.fields.put("_TRAILING", s.substring(pos));
        return r;
    }

    static Parsed parseCsvWithHeader(List<String> lines, String[] keyCols, String keySep, String fileCol) {
        Parsed p = new Parsed();
        if (lines.isEmpty()) return p;
        String[] header = lines.get(0).split(",", -1);
        Rec h = new Rec("header");
        h.fields.put("COLUMNS", lines.get(0));
        p.add(h);
        for (int i = 1; i < lines.size(); i++) {
            String s = lines.get(i);
            String[] v = s.split(",", -1);
            Rec r = new Rec("");
            for (int c = 0; c < Math.max(header.length, v.length); c++) {
                String name = c < header.length ? header[c] : "_COL" + (c + 1);
                String val = c < v.length ? v[c] : "";
                if (name.equals(fileCol)) val = basename(val);
                if (name.equals("ELAPSED_MS")) val = "<elapsed>";
                r.fields.put(name, val);
            }
            r.fields.put("_FIELDS", String.valueOf(v.length));
            p.add(rekey(r, key(r, keyCols, keySep, i + 1)));
        }
        return p;
    }

    static Parsed parseDelimited(List<String> lines, String sep, String[] names, String[] keyCols) {
        Parsed p = new Parsed();
        for (int i = 0; i < lines.size(); i++) {
            String s = lines.get(i);
            if (s.length() == 0) continue;
            // last column takes the remainder (reject RAW may itself contain the delimiter)
            String[] v = s.split(Pattern.quote(sep), names == REJ ? names.length : -1);
            Rec r = new Rec("");
            for (int c = 0; c < Math.max(names.length, v.length); c++) {
                String name = c < names.length ? names[c] : "_COL" + (c + 1);
                String val = c < v.length ? v[c] : "";
                if (names == REJ && name.equals("FILE")) val = basename(val);
                r.fields.put(name, val);
            }
            r.fields.put("_FIELDS", String.valueOf(v.length));
            p.add(rekey(r, key(r, keyCols, names == REJ ? "-" : "|", i + 1)));
        }
        return p;
    }

    static String key(Rec r, String[] cols, String sep, int line) {
        StringBuilder b = new StringBuilder();
        for (int i = 0; i < cols.length; i++) {
            String v = r.fields.get(cols[i]);
            if (v == null || v.length() == 0) return "line " + line;
            if (i > 0) b.append(sep);
            b.append(v);
        }
        return b.toString();
    }

    // ------------------------------------------------------------------ input identifiers

    /** "STREAM|file|pos" -> "chargingId=10002 seq=3" / "mscSeq=17" / "msgId=M0001", read from the golden input. */
    static Map<String, String> inputIds(File inputDir) throws IOException {
        Map<String, String> m = new LinkedHashMap<String, String>();
        File[] streams = inputDir == null ? null : inputDir.listFiles();
        if (streams == null) return m;
        for (File sd : streams) {
            File[] fs = sd.listFiles();
            if (fs == null) continue;
            for (File f : fs) {
                String pre = sd.getName() + "|" + f.getName() + "|";
                if (f.getName().endsWith(".ber")) {
                    try {
                        berIds(f, pre, m);
                    } catch (RuntimeException e) {
                        // identifiers are best effort; a truncated BER file just yields fewer of them
                    }
                    continue;
                }
                int pos = 0;
                for (String s : lines(Arrays.asList(f))) {
                    if (s.trim().length() == 0 || s.startsWith("#") || s.startsWith("RECORD_TYPE")) continue;
                    pos++;
                    if (s.indexOf(',') >= 0) {
                        String[] v = s.split(",", -1);
                        if (v.length > 2) m.put(pre + pos, "chargingId=" + v[1] + " seq=" + v[2]);
                    } else if (s.indexOf('|') > 0) {
                        m.put(pre + pos, "msgId=" + s.substring(0, s.indexOf('|')));
                    }
                }
            }
        }
        return m;
    }

    static void berIds(File f, String pre, Map<String, String> m) throws IOException {
        byte[] b = readAll(f);
        int i = 0, pos = 0;
        while (i < b.length) {
            int tag = b[i++] & 0xFF;
            if (tag == 0x00) continue;
            int[] len = berLen(b, i);
            if (len[0] < 0) break;
            i = len[1];
            pos++;
            int end = Math.min(b.length, i + len[0]);
            int j = i;
            while (j + 1 < end) {
                int t = b[j++] & 0xFF;
                int[] l = berLen(b, j);
                if (l[0] < 0) break;
                j = l[1];
                if (t == 0x89) {
                    long v = 0;
                    for (int k = 0; k < l[0]; k++) v = (k == 0 ? (long) b[j] : (v << 8) | (b[j + k] & 0xFF));
                    m.put(pre + pos, "mscSeq=" + v);
                }
                j += l[0];
            }
            i = end;
        }
    }

    static int[] berLen(byte[] b, int i) {
        int first = b[i++] & 0xFF;
        if (first < 0x80) return new int[] { first, i };
        int len = 0;
        for (int k = 0; k < (first & 0x7F); k++) len = (len << 8) | (b[i++] & 0xFF);
        return new int[] { len, i };
    }

    static byte[] readAll(File f) throws IOException {
        InputStream in = new FileInputStream(f);
        try {
            ByteArrayOutputStream o = new ByteArrayOutputStream();
            byte[] buf = new byte[8192];
            int n;
            while ((n = in.read(buf)) > 0) o.write(buf, 0, n);
            return o.toByteArray();
        } finally {
            in.close();
        }
    }

    /** Human-readable identifiers for a record: msisdn, record id, and the input-level ids if known. */
    static String ids(Rec r, String set, Map<String, String> sourceFiles, Map<String, String> inIds) {
        StringBuilder b = new StringBuilder();
        String msisdn = r.fields.get("MSISDN");
        if (msisdn != null && msisdn.trim().length() > 0) b.append("msisdn=").append(msisdn.trim()).append(' ');
        String stream = null, pos = null, file = null;
        String rid = r.fields.get("RECORD_ID");
        if (rid != null && rid.trim().lastIndexOf('-') > 0) {
            rid = rid.trim();
            stream = rid.substring(0, rid.lastIndexOf('-'));
            pos = rid.substring(rid.lastIndexOf('-') + 1);
        } else if (r.fields.containsKey("SOURCE_POS")) {
            stream = r.fields.get("SOURCE_STREAM");
            pos = r.fields.get("SOURCE_POS");
            file = r.fields.get("SOURCE_FILE");
        } else if (r.fields.containsKey("POS") && r.fields.containsKey("CODE")) {
            stream = r.fields.get("STREAM");
            pos = r.fields.get("POS");
            file = r.fields.get("FILE");
        }
        if (stream != null) {
            b.append("record=").append(stream).append('-').append(pos).append(' ');
            if (file == null) file = sourceFiles.get(set);
            String in = file == null ? null : inIds.get(stream + "|" + file + "|" + pos);
            if (in != null) b.append(in).append(' ');
        }
        return b.toString().trim();
    }

    // ------------------------------------------------------------------ compare

    public static Result compare(File golden, File actual) throws IOException {
        return compare(golden, actual, new File(golden, "input"));
    }

    public static Result compare(File golden, File actual, File inputDir) throws IOException {
        Result res = new Result();
        Map<String, List<File>> g = scan(golden);
        Map<String, List<File>> a = scan(actual);
        Map<String, Parsed> gp = new LinkedHashMap<String, Parsed>();
        Map<String, Parsed> ap = new LinkedHashMap<String, Parsed>();
        for (Map.Entry<String, List<File>> e : g.entrySet()) gp.put(e.getKey(), parse(e.getKey(), e.getValue()));
        for (Map.Entry<String, List<File>> e : a.entrySet()) ap.put(e.getKey(), parse(e.getKey(), e.getValue()));

        // output set (STREAM_seq) -> source input file, from DWH / reject rows
        Map<String, String> sourceFiles = new LinkedHashMap<String, String>();
        for (Map<String, Parsed> side : Arrays.asList(gp, ap)) {
            for (Map.Entry<String, Parsed> e : side.entrySet()) {
                for (Rec r : e.getValue().recs.values()) {
                    String f = r.fields.containsKey("SOURCE_FILE") ? r.fields.get("SOURCE_FILE")
                            : r.fields.containsKey("CODE") ? r.fields.get("FILE") : null;
                    if (f != null && !sourceFiles.containsKey(outputSet(e.getKey()))) sourceFiles.put(outputSet(e.getKey()), f);
                }
            }
        }
        Map<String, String> inIds = inputIds(inputDir);

        TreeSet<String> keys = new TreeSet<String>(g.keySet());
        keys.addAll(a.keySet());
        for (String fk : keys) {
            Parsed gf = gp.get(fk), af = ap.get(fk);
            if (af == null) {
                res.missingFiles++;
                res.diffs.add("MISSING-FILE " + fk + " (" + gf.recs.size() + " records in golden, file not produced)");
                continue;
            }
            if (gf == null) {
                res.extraFiles++;
                res.diffs.add("EXTRA-FILE   " + fk + " (" + af.recs.size() + " records, not in golden)");
                continue;
            }
            res.files++;
            String set = outputSet(fk);
            for (Map.Entry<String, Rec> e : gf.recs.entrySet()) {
                Rec gr = e.getValue();
                Rec ar = af.recs.get(e.getKey());
                String id = ids(gr, set, sourceFiles, inIds);
                String where = fk + " " + e.getKey() + (id.length() > 0 ? " [" + id + "]" : "");
                if (ar == null) {
                    res.missingRecords++;
                    res.diffs.add("MISSING      " + where + " (record only in golden)");
                    continue;
                }
                res.records++;
                TreeSet<String> names = new TreeSet<String>(gr.fields.keySet());
                names.addAll(ar.fields.keySet());
                for (String fn : gr.fields.keySet()) names.remove(fn);
                List<String> ordered = new ArrayList<String>(gr.fields.keySet());
                ordered.addAll(names);
                for (String fn : ordered) {
                    res.fields++;
                    String gv = gr.fields.get(fn), av = ar.fields.get(fn);
                    if (gv == null ? av != null : !gv.equals(av)) {
                        res.fieldMismatches++;
                        res.diffs.add("FIELD        " + where + " " + fn + ": golden=" + q(gv) + " actual=" + q(av));
                    }
                }
            }
            for (Map.Entry<String, Rec> e : af.recs.entrySet()) {
                if (gf.recs.containsKey(e.getKey())) continue;
                res.extraRecords++;
                String id = ids(e.getValue(), set, sourceFiles, inIds);
                res.diffs.add("EXTRA        " + fk + " " + e.getKey() + (id.length() > 0 ? " [" + id + "]" : "")
                        + " (record not in golden)");
            }
        }
        return res;
    }

    static String q(String s) {
        return s == null ? "<absent>" : "'" + s + "'";
    }

    // ------------------------------------------------------------------ main

    static void copyTree(File from, File to) throws IOException {
        if (from.isDirectory()) {
            to.mkdirs();
            String[] c = from.list();
            Arrays.sort(c);
            for (String n : c) copyTree(new File(from, n), new File(to, n));
        } else {
            Files.copy(from.toPath(), to.toPath(), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES);
        }
    }

    static void usage(PrintStream o) {
        o.println("usage: GoldenDiff --golden DIR (--actual DIR | --runner SPEC [--work DIR]) [--input DIR] [--max N]");
        o.println("  --actual DIR   output tree already produced by the implementation under test (output/**, audit/*)");
        o.println("  --runner SPEC  shell command run as 'SPEC <inputDir> <outputDir>', or class:NAME implementing GoldenDiff.Runner");
        o.println("  --work DIR     scratch dir for --runner (default: ./target/golden-diff)");
        o.println("  --input DIR    golden input (default: <golden>/input), used for runners and record identifiers");
        o.println("  --max N        print at most N differences (default 500, 0 = all)");
        o.println("exit: 0 identical, 1 differences, 2 usage/runner error");
    }

    public static void main(String[] args) throws Exception {
        String golden = null, actual = null, runner = null, work = "target/golden-diff", input = null;
        int max = 500;
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            String v = i + 1 < args.length ? args[i + 1] : null;
            if ("--golden".equals(a)) golden = args[++i];
            else if ("--actual".equals(a)) actual = args[++i];
            else if ("--runner".equals(a)) runner = args[++i];
            else if ("--work".equals(a)) work = args[++i];
            else if ("--input".equals(a)) input = args[++i];
            else if ("--max".equals(a) && v != null) max = Integer.parseInt(args[++i]);
            else {
                usage(System.err);
                System.exit(2);
            }
        }
        if (golden == null || (actual == null) == (runner == null)) {
            usage(System.err);
            System.exit(2);
        }
        File g = new File(golden);
        File in = input != null ? new File(input) : new File(g, "input");
        File act;
        if (runner != null) {
            File w = new File(work);
            File win = new File(w, "input");
            act = new File(w, "actual");
            deleteTree(win);
            deleteTree(act);
            copyTree(in, win); // runners may consume / archive their input
            act.mkdirs();
            System.out.println("GoldenDiff: running " + runner + " " + win + " " + act);
            try {
                runner(runner).run(win, act);
            } catch (Exception e) {
                System.err.println("GoldenDiff: runner failed: " + e);
                System.exit(2);
            }
        } else {
            act = new File(actual);
        }
        Result r = compare(g, act, in);
        int shown = 0;
        for (String d : r.diffs) {
            if (max > 0 && shown++ >= max) {
                System.out.println("... " + (r.diffs.size() - max) + " more differences not shown (--max 0 shows all)");
                break;
            }
            System.out.println(d);
        }
        System.out.println("GoldenDiff: " + r.summary());
        System.out.println(r.identical() ? "RESULT: IDENTICAL to golden " + g : "RESULT: DIFFERENT from golden " + g);
        System.exit(r.identical() ? 0 : 1);
    }

    static void deleteTree(File f) {
        File[] c = Files.isSymbolicLink(f.toPath()) ? null : f.listFiles();
        if (c != null) for (File x : c) deleteTree(x);
        f.delete();
    }
}
