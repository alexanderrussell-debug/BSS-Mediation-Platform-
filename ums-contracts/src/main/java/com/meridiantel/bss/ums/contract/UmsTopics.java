package com.meridiantel.bss.ums.contract;

/** Kafka topics between UMS services and the headers every message carries. */
public final class UmsTopics {

    /** {@link com.meridiantel.bss.ums.avro.UsageRawEvent}: decoded records. */
    public static final String USAGE_RAW = "usage.raw";
    /** {@link com.meridiantel.bss.ums.avro.UsageRejectedEvent}: undecodable records (R00). */
    public static final String USAGE_REJECTED = "usage.rejected";
    /** {@link com.meridiantel.bss.ums.avro.DecodedFileEvent}: one per decoded file, after its records. */
    public static final String USAGE_FILES = "usage.files";
    /** {@link com.meridiantel.bss.ums.avro.NormalizedRecordEvent}: validated, normalised records for dedup-aggregation-svc. */
    public static final String USAGE_NORMALIZED = "usage.normalized";
    /** {@link com.meridiantel.bss.ums.avro.DedupResultEvent}: dedup + aggregate outcome per record. */
    public static final String USAGE_DEDUPED = "usage.deduped";
    /** {@link com.meridiantel.bss.ums.avro.DedupMarkEvent}: records of a segment that survived enrichment. */
    public static final String USAGE_DEDUP_MARKS = "usage.dedup.marks";
    /** {@link com.meridiantel.bss.ums.avro.DedupFileEvent}: segment / commit progress of a file in dedup-aggregation-svc. */
    public static final String USAGE_DEDUP_FILES = "usage.dedup.files";

    /** Header with the schema the value was written with, e.g. {@code usage.raw/v1}. */
    public static final String HEADER_SCHEMA = "ums-schema";

    private UmsTopics() {
    }

    /** Message key of every record of a file: {@code <sourceStream>/<sourceFile>}. */
    public static String key(String sourceStream, String sourceFile) {
        return sourceStream + "/" + sourceFile;
    }
}
