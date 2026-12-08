package com.meridiantel.bss.ums.audit;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.meridiantel.bss.ums.core.ControlTotals;
import com.meridiantel.bss.ums.util.DateUtil;

/**
 * Control totals per input file, one CSV per day. Revenue Assurance loads this into their RA tool.
 */
public class AuditLogger {

    private static final Logger log = LoggerFactory.getLogger(AuditLogger.class);

    private String auditDir;

    public synchronized void write(ControlTotals ct) {
        File dir = new File(auditDir);
        dir.mkdirs();
        File f = new File(dir, "control_totals_" + DateUtil.today() + ".csv");
        boolean newFile = !f.exists();
        try {
            Writer w = new OutputStreamWriter(new FileOutputStream(f, true), StandardCharsets.ISO_8859_1);
            if (newFile) {
                w.write("STREAM,FILE,INPUT,REJECTED,DUPLICATES,FILTERED,HELD,WRITTEN,FRAUD,DURATION_SEC,VOLUME_BYTES,ELAPSED_MS,BALANCED,STATUS\n");
            }
            w.write(ct.stream + "," + ct.fileName + "," + ct.input + "," + ct.rejected + "," + ct.duplicates + "," + ct.filtered
                    + "," + ct.held + "," + ct.written + "," + ct.fraud + "," + ct.totalDurationSec + "," + ct.totalVolumeBytes
                    + "," + (ct.endMs - ct.startMs) + "," + (ct.isBalanced() ? "Y" : "N") + "," + ct.status + "\n");
            w.close();
        } catch (IOException e) {
            log.error("Could not write control totals: " + ct, e);
        }
    }

    public void setAuditDir(String auditDir) { this.auditDir = auditDir; }
}
