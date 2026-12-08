package com.meridiantel.bss.ums.output;

import java.io.IOException;
import java.util.Date;

import com.meridiantel.bss.ums.billingsvc.BillingSinkFactory;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.util.DateUtil;

/**
 * All output files for one input file.
 */
public class OutputSet {

    public BillingSink billing;
    public DwhCsvWriter dwh;
    public FraudFeedWriter fraud;
    public OcsReconWriter ocs;
    public RejectWriter reject;

    public static OutputSet open(String dataDir, StreamConfig cfg) throws IOException {
        return open(dataDir, cfg, null, new BillingSinkFactory());
    }

    public static OutputSet open(String dataDir, StreamConfig cfg, String sourceFile,
            BillingSinkFactory billingSinkFactory) throws IOException {
        long seq = FileSequence.nextSeq(dataDir + "/state", cfg.getName());
        String ts = DateUtil.format(new Date(), "yyyyMMddHHmmss", cfg.getTimezone());
        String base = cfg.getName() + "_" + ts + "_" + seq;
        OutputSet o = new OutputSet();
        o.billing = billingSinkFactory.open(dataDir, cfg, sourceFile, seq, ts);
        o.dwh = new DwhCsvWriter(dataDir + "/output/dwh", "DWH_" + base + ".csv");
        o.fraud = new FraudFeedWriter(dataDir + "/output/fraud", "FMS_" + base + ".txt");
        o.ocs = new OcsReconWriter(dataDir + "/output/ocs", "OCS_" + base + ".txt");
        o.reject = new RejectWriter(dataDir + "/output/reject", "REJ_" + base + ".txt");
        return o;
    }

    public void finish() throws IOException {
        billing.finish();
    }

    public void closeAll() {
        billing.close();
        dwh.close();
        fraud.close();
        ocs.close();
        reject.close();
    }
}
