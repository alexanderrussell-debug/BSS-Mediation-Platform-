package com.meridiantel.bss.ums.process;

import java.io.IOException;

import com.meridiantel.bss.ums.core.ControlTotals;
import com.meridiantel.bss.ums.core.StreamConfig;
import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.output.FraudFeedWriter;

/** In-process fraud stage (ums.fraud.mode=local): FraudRule, FMS line written as each record is screened. */
public class LocalFraudStage implements FraudStage {

    private final FraudRule rule;

    public LocalFraudStage(FraudRule rule) {
        this.rule = rule;
    }

    @Override
    public Screening open(StreamConfig cfg, String fileName, FraudFeedWriter feed, ControlTotals ct) {
        return new Screening() {
            @Override
            public void screen(UsageRecord u) throws IOException {
                if (rule.isSuspicious(u)) {
                    feed.write(u);
                    ct.fraud++;
                }
            }

            @Override
            public void complete() {
            }
        };
    }
}
