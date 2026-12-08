package com.meridiantel.bss.ums.svc.fraud.screen;

import org.springframework.stereotype.Service;

import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.process.FmsFeedRecord;
import com.meridiantel.bss.ums.process.FraudRule;
import com.meridiantel.bss.ums.svc.fraud.FraudProperties;

/** The fraud stage: the ums-core FraudRule (same thresholds as UMS by default) and the FMS feed line. */
@Service
public class FraudScreening {

    private final FraudRule rule = new FraudRule();

    public FraudScreening(FraudProperties p) {
        rule.setLongCallSec(p.longCallSec());
        rule.setRoamingCallSec(p.roamingCallSec());
        rule.setRoamingDataBytes(p.roamingDataBytes());
    }

    public Verdict screen(UsageRecord u) {
        return rule.isSuspicious(u) ? new Verdict(true, FmsFeedRecord.format(u)) : new Verdict(false, null);
    }

    /** @param fmsRecord FMS fraud feed line, null when not suspicious */
    public record Verdict(boolean suspicious, String fmsRecord) {
    }
}
