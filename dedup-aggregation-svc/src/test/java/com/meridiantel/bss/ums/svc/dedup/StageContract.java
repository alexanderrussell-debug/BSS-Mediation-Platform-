package com.meridiantel.bss.ums.svc.dedup;

import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.function.Predicate;

import com.meridiantel.bss.ums.contract.UsageRecordMapper;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.UmsConstants;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.decode.DecoderFactory;
import com.meridiantel.bss.ums.process.DuplicateChecker;
import com.meridiantel.bss.ums.process.PartialCdrAggregator;

/** The in-process side of the contract and the golden-master input. */
final class StageContract {

    static final File GOLDEN_INPUT = new File("../ums-mediation/golden-master/golden/input");
    static final File UMS_PROPERTIES = new File("../ums-mediation/src/main/resources/ums.properties");
    /** golden-master serial order (container-run.sh GM_STREAMS) */
    static final List<String> STREAMS = List.of("MSC_SG", "MSC_ID", "PGW_SG", "SMSC_SG");

    private StageContract() {
    }

    static String describe(UsageRecord u) {
        return UsageRecordMapper.toAvro(u).toString();
    }

    /**
     * Golden input decoded with the ums-core decoders, one list per file in serial golden order,
     * without the records validation rejects before the stage (R00, no type, no start time).
     */
    static List<List<UsageRecord>> goldenFiles() throws Exception {
        Properties ums = new Properties();
        try (InputStream in = new FileInputStream(UMS_PROPERTIES)) {
            ums.load(in);
        }
        List<List<UsageRecord>> files = new ArrayList<>();
        for (String s : STREAMS) {
            StreamConfig cfg = new StreamConfig();
            cfg.setName(s);
            cfg.setType(ums.getProperty("stream." + s + ".type"));
            cfg.setTimezone(ums.getProperty("stream." + s + ".timezone"));
            cfg.setCountry(ums.getProperty("stream." + s + ".country"));
            File[] in = new File(GOLDEN_INPUT, s).listFiles();
            if (in == null) {
                throw new IllegalStateException("golden input missing: " + GOLDEN_INPUT.getAbsolutePath());
            }
            Arrays.sort(in);
            for (File f : in) {
                List<UsageRecord> l = new ArrayList<>();
                for (Object o : new DecoderFactory().getDecoder(cfg.getType()).decode(f, cfg)) {
                    UsageRecord u = (UsageRecord) o;
                    if (u.getExtra().get("DECODE_ERROR") == null && u.getRecordType() != null && u.getStartTime() != null) {
                        l.add(u);
                    }
                }
                files.add(l);
            }
        }
        return files;
    }

    /** StreamProcessor's in-process chain from dedup to the second markProcessed (UMS-301). */
    static List<String> inProcess(DuplicateChecker d, PartialCdrAggregator a, List<UsageRecord> recs, Predicate<UsageRecord> rejected) {
        List<String> out = new ArrayList<>();
        for (UsageRecord u : recs) {
            if (d.isDuplicate(u)) {
                out.add("DUP");
                continue;
            }
            if (UmsConstants.RT_DATA.equals(u.getRecordType())) {
                UsageRecord session = a.add(u);
                if (session == null) {
                    d.markProcessed(u);
                    out.add("HELD");
                    continue;
                }
                u = session;
            }
            if (rejected.test(u)) {
                out.add("REJ " + describe(u));
                continue;
            }
            out.add(d.markProcessed(u) ? "OUT " + describe(u) : "DUP");
        }
        return out;
    }

    static List<UsageRecord> copy(List<UsageRecord> l) {
        List<UsageRecord> c = new ArrayList<>();
        for (UsageRecord u : l) {
            c.add(UsageRecordMapper.fromAvro(UsageRecordMapper.toAvro(u)));
        }
        return c;
    }
}
