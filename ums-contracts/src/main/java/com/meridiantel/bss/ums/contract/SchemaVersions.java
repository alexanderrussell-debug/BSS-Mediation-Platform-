package com.meridiantel.bss.ums.contract;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.avro.Schema;

/**
 * Released value schemas per topic: {@code schemas/<topic>/v1.avsc .. vN.avsc} on the classpath.
 * The generated class is always the latest version; older ones are kept so consumers can read
 * messages written by producers that have not upgraded yet (and SchemaContractTest can check that
 * every new version stays compatible). Never edit a released file - add v(N+1).
 */
public final class SchemaVersions {

    /** Current (latest released) version of the three decoder topics. */
    public static final int USAGE_RAW_VERSION = 1;
    public static final int USAGE_REJECTED_VERSION = 1;
    public static final int USAGE_FILES_VERSION = 1;
    /** Current version of the dedup-aggregation-svc topics. */
    public static final int USAGE_NORMALIZED_VERSION = 1;
    public static final int USAGE_DEDUPED_VERSION = 1;
    public static final int USAGE_DEDUP_MARKS_VERSION = 1;
    public static final int USAGE_DEDUP_FILES_VERSION = 1;

    private SchemaVersions() {
    }

    public static int current(String topic) {
        switch (topic) {
            case UmsTopics.USAGE_RAW: return USAGE_RAW_VERSION;
            case UmsTopics.USAGE_REJECTED: return USAGE_REJECTED_VERSION;
            case UmsTopics.USAGE_FILES: return USAGE_FILES_VERSION;
            case UmsTopics.USAGE_NORMALIZED: return USAGE_NORMALIZED_VERSION;
            case UmsTopics.USAGE_DEDUPED: return USAGE_DEDUPED_VERSION;
            case UmsTopics.USAGE_DEDUP_MARKS: return USAGE_DEDUP_MARKS_VERSION;
            case UmsTopics.USAGE_DEDUP_FILES: return USAGE_DEDUP_FILES_VERSION;
            default: throw new IllegalArgumentException("unknown topic " + topic);
        }
    }

    /** {@code usage.raw/v1}: value of the {@link UmsTopics#HEADER_SCHEMA} header. */
    public static String header(String topic) {
        return topic + "/v" + current(topic);
    }

    public static Schema load(String topic, int version) {
        String res = "/schemas/" + topic + "/v" + version + ".avsc";
        try (InputStream in = SchemaVersions.class.getResourceAsStream(res)) {
            if (in == null) {
                throw new IllegalArgumentException("no released schema " + res);
            }
            return new Schema.Parser().parse(in);
        } catch (IOException e) {
            throw new UncheckedIOException(res, e);
        }
    }

    /** Every released version of a topic's value schema, oldest first. */
    public static List<Schema> released(String topic) {
        List<Schema> l = new ArrayList<>();
        for (int v = 1; v <= current(topic); v++) {
            l.add(load(topic, v));
        }
        return l;
    }
}
