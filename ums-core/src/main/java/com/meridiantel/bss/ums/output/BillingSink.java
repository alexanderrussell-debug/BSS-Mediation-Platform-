package com.meridiantel.bss.ums.output;

import java.io.IOException;

import com.meridiantel.bss.ums.core.UsageRecord;

/**
 * Sink for postpaid billing records of one input file. Local mode writes directly through
 * {@link BillingUdrWriter}; Kafka mode publishes to {@code billcore-udr-adapter}.
 */
public interface BillingSink {

    void write(UsageRecord u) throws IOException;

    /** Called after all records of the input file have been written without error. */
    default void finish() throws IOException {
    }

    void close();
}
