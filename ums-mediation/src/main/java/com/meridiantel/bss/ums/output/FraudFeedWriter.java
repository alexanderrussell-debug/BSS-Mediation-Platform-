package com.meridiantel.bss.ums.output;

import java.io.IOException;

import com.meridiantel.bss.ums.core.UsageRecord;
import com.meridiantel.bss.ums.process.FmsFeedRecord;

/** Near-real-time feed for the FMS. */
public class FraudFeedWriter extends OutputFile {

    public FraudFeedWriter(String dir, String name) throws IOException {
        super(dir, name);
    }

    public void write(UsageRecord u) throws IOException {
        write(FmsFeedRecord.format(u));
    }

    /** A line already formatted by {@link FmsFeedRecord} (fraud-svc verdicts). */
    public void write(String fmsRecord) throws IOException {
        line(fmsRecord);
        count++;
    }
}
