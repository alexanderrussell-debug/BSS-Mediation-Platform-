package com.meridiantel.bss.ums.svc.billcore.udr;

import java.io.IOException;
import java.util.Date;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.output.BillingUdrWriter;
import com.meridiantel.bss.ums.output.FileSequence;
import com.meridiantel.bss.ums.svc.billcore.BillcoreProperties;
import com.meridiantel.bss.ums.util.DateUtil;

/**
 * Writes fixed-width ISO-8859-1 BillCore UDR v2 files using the shared {@link BillingUdrWriter}
 * and {@link FileSequence} from {@code ums-core}.
 */
@Service
public class BillcoreUdrService {

    private static final Logger log = LoggerFactory.getLogger(BillcoreUdrService.class);

    private final BillcoreProperties props;

    public BillcoreUdrService(BillcoreProperties props) {
        this.props = props;
    }

    public WrittenUdrFile writeBatch(BillingFileBatch batch) {
        long seq = 0;
        try {
            seq = FileSequence.nextSeq(props.stateDir(), batch.sourceStream());
            String ts = DateUtil.format(new Date(), "yyyyMMddHHmmss", batch.timezone());
            String fileName = "UDR_" + batch.sourceStream() + "_" + ts + "_" + seq + ".dat";
            BillingUdrWriter writer = new BillingUdrWriter(
                    props.outputDir(), fileName, seq, batch.sourceStream(), batch.timezone());
            try {
                for (UsageRecord u : batch.records()) {
                    writer.write(u);
                }
            } finally {
                writer.close();
            }
            if (batch.records().isEmpty()) {
                log.info("{}: {} had 0 postpaid records (seq={}, no UDR file written)",
                        batch.sourceStream(), batch.sourceFile(), seq);
                return WrittenUdrFile.empty(batch.handoffId(), batch.sourceStream(), batch.sourceFile(), seq);
            }
            log.info("{}: wrote {} ({} records, seq={}) for {}",
                    batch.sourceStream(), fileName, batch.records().size(), seq, batch.sourceFile());
            return WrittenUdrFile.written(batch.handoffId(), batch.sourceStream(), batch.sourceFile(),
                    seq, fileName, batch.records().size());
        } catch (IOException | RuntimeException e) {
            log.error("{}: failed writing BillCore UDR for {}", batch.sourceStream(), batch.sourceFile(), e);
            return WrittenUdrFile.failed(batch.handoffId(), batch.sourceStream(), batch.sourceFile(),
                    seq, e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName());
        }
    }
}
