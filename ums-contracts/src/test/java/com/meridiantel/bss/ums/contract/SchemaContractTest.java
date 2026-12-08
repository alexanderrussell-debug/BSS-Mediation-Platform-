package com.meridiantel.bss.ums.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;

import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.avro.SchemaCompatibility.SchemaCompatibilityType;
import org.apache.avro.SchemaNormalization;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import com.meridiantel.bss.ums.avro.DecodedFileEvent;
import com.meridiantel.bss.ums.avro.DedupFileEvent;
import com.meridiantel.bss.ums.avro.DedupMarkEvent;
import com.meridiantel.bss.ums.avro.DedupResultEvent;
import com.meridiantel.bss.ums.avro.NormalizedRecordEvent;
import com.meridiantel.bss.ums.avro.UsageRawEvent;
import com.meridiantel.bss.ums.avro.UsageRejectedEvent;

/**
 * Schema evolution contract for the decoder and dedup-aggregation-svc topics:
 * <ul>
 * <li>a released version never changes (its fingerprint is pinned here - that is also the
 *     fingerprint inside every message written with it);</li>
 * <li>the generated class is exactly the latest released version;</li>
 * <li>every version is backward and forward compatible with every other one, so producers and
 *     consumers can be upgraded in any order.</li>
 * </ul>
 * Changing a schema: copy the new schema to schemas/&lt;topic&gt;/v(N+1).avsc, bump the version in
 * {@link SchemaVersions}, add its fingerprint below.
 */
public class SchemaContractTest {

    @ParameterizedTest
    @CsvSource({
        "usage.raw,      1, 0715f12994fc2448",
        "usage.rejected, 1, ecd99d2ee9cfb3ef",
        "usage.files,    1, 74cdbc123bbe5537",
        "usage.normalized,  1, 49107a72ef821089",
        "usage.deduped,     1, f87497f9554b1d61",
        "usage.dedup.marks, 1, ecf21333332a378c",
        "usage.dedup.files, 1, a7c049d1edf7c404",
    })
    public void releasedVersionIsFrozen(String topic, int version, String fingerprint) {
        Schema s = SchemaVersions.load(topic, version);
        assertEquals(fingerprint, String.format("%016x", SchemaNormalization.parsingFingerprint64(s)),
                topic + " v" + version + " was edited after release - add a new version instead");
    }

    @ParameterizedTest
    @CsvSource({"usage.raw", "usage.rejected", "usage.files", "usage.normalized", "usage.deduped", "usage.dedup.marks", "usage.dedup.files"})
    public void generatedClassIsLatestVersion(String topic) {
        Schema current = switch (topic) {
            case UmsTopics.USAGE_RAW -> UsageRawEvent.getClassSchema();
            case UmsTopics.USAGE_REJECTED -> UsageRejectedEvent.getClassSchema();
            case UmsTopics.USAGE_NORMALIZED -> NormalizedRecordEvent.getClassSchema();
            case UmsTopics.USAGE_DEDUPED -> DedupResultEvent.getClassSchema();
            case UmsTopics.USAGE_DEDUP_MARKS -> DedupMarkEvent.getClassSchema();
            case UmsTopics.USAGE_DEDUP_FILES -> DedupFileEvent.getClassSchema();
            default -> DecodedFileEvent.getClassSchema();
        };
        List<Schema> released = SchemaVersions.released(topic);
        assertEquals(SchemaNormalization.toParsingForm(released.get(released.size() - 1)),
                SchemaNormalization.toParsingForm(current),
                topic + ": src/main/avro differs from the latest released schema - release it as a new version");
    }

    @ParameterizedTest
    @CsvSource({"usage.raw", "usage.rejected", "usage.files", "usage.normalized", "usage.deduped", "usage.dedup.marks", "usage.dedup.files"})
    public void allVersionsAreMutuallyCompatible(String topic) {
        List<Schema> released = SchemaVersions.released(topic);
        for (int r = 0; r < released.size(); r++) {
            for (int w = 0; w < released.size(); w++) {
                SchemaCompatibility.SchemaPairCompatibility c =
                        SchemaCompatibility.checkReaderWriterCompatibility(released.get(r), released.get(w));
                assertEquals(SchemaCompatibilityType.COMPATIBLE, c.getType(),
                        topic + ": reader v" + (r + 1) + " cannot read writer v" + (w + 1) + ": " + c.getDescription());
            }
        }
    }
}
