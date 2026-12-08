package com.meridiantel.bss.ums.contract;

/** Kafka topics between UMS services and the headers every message carries. */
public final class UmsTopics {

    /** {@link com.meridiantel.bss.ums.avro.UsageRawEvent}: decoded records. */
    public static final String USAGE_RAW = "usage.raw";
    /** {@link com.meridiantel.bss.ums.avro.UsageRejectedEvent}: undecodable records (R00). */
    public static final String USAGE_REJECTED = "usage.rejected";
    /** {@link com.meridiantel.bss.ums.avro.DecodedFileEvent}: one per decoded file, after its records. */
    public static final String USAGE_FILES = "usage.files";

    /** {@link com.meridiantel.bss.ums.avro.UsageBillingEvent}: postpaid records for BillCore UDR v2 output. */
    public static final String USAGE_BILLING = "usage.billing";
    /** {@link com.meridiantel.bss.ums.avro.BillingFileEvent}: end of a file's postpaid records. */
    public static final String USAGE_BILLING_FILES = "usage.billing.files";
    /** {@link com.meridiantel.bss.ums.avro.BillcoreFileEvent}: UDR v2 file written by billcore-udr-adapter. */
    public static final String USAGE_BILLCORE_FILES = "usage.billcore.files";

    /** Header with the schema the value was written with, e.g. {@code usage.raw/v1}. */
    public static final String HEADER_SCHEMA = "ums-schema";

    private UmsTopics() {
    }

    /** Message key of every record of a file: {@code <sourceStream>/<sourceFile>}. */
    public static String key(String sourceStream, String sourceFile) {
        return sourceStream + "/" + sourceFile;
    }
}
