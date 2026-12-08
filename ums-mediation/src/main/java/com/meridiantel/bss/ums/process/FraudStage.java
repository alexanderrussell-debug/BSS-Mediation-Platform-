package com.meridiantel.bss.ums.process;

import java.io.IOException;

import com.meridiantel.bss.ums.core.ControlTotals;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.output.FraudFeedWriter;

/**
 * The fraud stage of one input file: every record that reaches distribution is screened, the
 * suspicious ones go to the file's FMS feed in screening order and are counted in ct.fraud.
 * ums.fraud.mode=local: {@link LocalFraudStage}; kafka: fraud-svc (KafkaFraudStage).
 */
public interface FraudStage {

    Screening open(StreamConfig cfg, String fileName, FraudFeedWriter feed, ControlTotals ct);

    interface Screening {

        void screen(UsageRecord u) throws IOException;

        /** After the last record of the file; an IOException fails the file like any processing error. */
        void complete() throws IOException;
    }
}
