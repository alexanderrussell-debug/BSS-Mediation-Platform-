package com.meridiantel.bss.ums.contract;

/** Kafka topics between UMS services and the headers every message carries. */
public final class UmsTopics {

    /** {@link com.meridiantel.bss.ums.avro.UsageRawEvent}: decoded records. */
    public static final String USAGE_RAW = "usage.raw";
    /** {@link com.meridiantel.bss.ums.avro.UsageRejectedEvent}: undecodable records (R00). */
    public static final String USAGE_REJECTED = "usage.rejected";
    /** {@link com.meridiantel.bss.ums.avro.DecodedFileEvent}: one per decoded file, after its records. */
    public static final String USAGE_FILES = "usage.files";

    /** {@link com.meridiantel.bss.ums.avro.EnrichRequestEvent}: records to enrich (UMS -&gt; enrichment-svc). */
    public static final String USAGE_ENRICH = "usage.enrich";
    /**
     * {@link com.meridiantel.bss.ums.avro.EnrichedRecordEvent}: enriched records. R10 / R20 rejects go to
     * {@link #USAGE_REJECTED} with {@code handoffId} = the batch id.
     */
    public static final String USAGE_ENRICHED = "usage.enriched";
    /** {@link com.meridiantel.bss.ums.avro.EnrichedBatchEvent}: one per enriched batch, after its records. */
    public static final String USAGE_ENRICHED_BATCHES = "usage.enriched.batches";

    /** Header with the schema the value was written with, e.g. {@code usage.raw/v1}. */
    public static final String HEADER_SCHEMA = "ums-schema";

    private UmsTopics() {
    }

    /** Message key of every record of a file: {@code <sourceStream>/<sourceFile>}. */
    public static String key(String sourceStream, String sourceFile) {
        return sourceStream + "/" + sourceFile;
    }
}
