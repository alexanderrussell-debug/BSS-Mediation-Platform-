package com.meridiantel.bss.ums.contract;

/** Kafka topics between UMS services and the headers every message carries. */
public final class UmsTopics {

    /** {@link com.meridiantel.bss.ums.avro.UsageRawEvent}: decoded records. */
    public static final String USAGE_RAW = "usage.raw";
    /** {@link com.meridiantel.bss.ums.avro.UsageRejectedEvent}: undecodable records (R00). */
    public static final String USAGE_REJECTED = "usage.rejected";
    /** {@link com.meridiantel.bss.ums.avro.DecodedFileEvent}: one per decoded file, after its records. */
    public static final String USAGE_FILES = "usage.files";
    /** {@link com.meridiantel.bss.ums.avro.FraudCandidateEvent}: enriched records to screen (UMS to fraud-svc). */
    public static final String USAGE_FRAUD_CANDIDATES = "usage.fraud.candidates";
    /** {@link com.meridiantel.bss.ums.avro.FraudVerdictEvent}: one verdict per candidate (fraud-svc to UMS). */
    public static final String USAGE_FRAUD = "usage.fraud";
    /** {@link com.meridiantel.bss.ums.avro.FraudFileEvent}: end of a file's screening, SCREENED or FAILED (fraud-svc to UMS). */
    public static final String USAGE_FRAUD_FILES = "usage.fraud.files";

    /** Header with the schema the value was written with, e.g. {@code usage.raw/v1}. */
    public static final String HEADER_SCHEMA = "ums-schema";
    /** usage.fraud.candidates: the screeningId, readable even when the value is not (fraud-svc then fails the screening). */
    public static final String HEADER_SCREENING_ID = "ums-screening-id";

    private UmsTopics() {
    }

    /** Message key of every record of a file: {@code <sourceStream>/<sourceFile>}. */
    public static String key(String sourceStream, String sourceFile) {
        return sourceStream + "/" + sourceFile;
    }
}
