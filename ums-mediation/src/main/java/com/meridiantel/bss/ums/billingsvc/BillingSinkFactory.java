package com.meridiantel.bss.ums.billingsvc;

import java.io.IOException;

import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.output.BillingSink;
import com.meridiantel.bss.ums.output.BillingUdrWriter;

/**
 * Factory for the BillCore UDR sink of one input file. Default implementation writes locally
 * through {@link BillingUdrWriter} ({@code ums.billing.mode=local}).
 */
public class BillingSinkFactory {

    public BillingSink open(String dataDir, StreamConfig cfg, String sourceFile, long seq, String ts)
            throws IOException {
        String base = cfg.getName() + "_" + ts + "_" + seq;
        return new BillingUdrWriter(dataDir + "/output/billing", "UDR_" + base + ".dat",
                seq, cfg.getName(), cfg.getTimezone());
    }
}
