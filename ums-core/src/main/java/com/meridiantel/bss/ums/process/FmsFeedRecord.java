package com.meridiantel.bss.ums.process;

import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.util.DateUtil;

/** One line of the FMS fraud feed (FMS_*.txt, ISO-8859-1): {@code msisdn;account;type;other;startUtc;duration;volume;zone;partner}. */
public final class FmsFeedRecord {

    private FmsFeedRecord() {
    }

    public static String format(UsageRecord u) {
        return u.getServedMsisdn() + ";" + u.getAccountNo() + ";" + u.getRecordType() + ";" + u.getOtherParty() + ";"
                + DateUtil.format(u.getStartTime(), "yyyyMMddHHmmss", "UTC") + ";" + u.getDurationSec() + ";"
                + u.getVolumeBytes() + ";" + u.getZone() + ";" + (u.isRoaming() ? u.getRoamingPartner() : "");
    }
}
