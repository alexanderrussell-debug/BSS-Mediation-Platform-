package com.meridiantel.bss.ums.contract;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.apache.avro.specific.SpecificRecord;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.Test;

import com.meridiantel.bss.ums.avro.DedupFileEvent;
import com.meridiantel.bss.ums.avro.DedupMarkEvent;
import com.meridiantel.bss.ums.avro.DedupOutcome;
import com.meridiantel.bss.ums.avro.DedupResultEvent;
import com.meridiantel.bss.ums.avro.DedupStatus;
import com.meridiantel.bss.ums.avro.NormalizedRecordEvent;
import com.meridiantel.bss.ums.core.UsageRecord;

/**
 * Wire contract of the dedup-aggregation-svc topics: src/test/resources/wire/&lt;topic&gt;-v1.bin
 * were written by the v1 producers and must stay readable; encoding the same events today must
 * give the same bytes. (Fixtures of a new version: run once with -Dums.wire.write=true.)
 */
public class DedupWireContractTest {

    static NormalizedRecordEvent normalized() {
        return NormalizedRecordEvent.newBuilder().setFileId("f-1").setRecordIndex(3).setRecordCount(4)
                .setRecord(UsageRecordMapper.toAvro(WireContractTest.sampleRecord())).build();
    }

    static DedupResultEvent deduped() {
        UsageRecord session = WireContractTest.sampleRecord();
        session.setPartialFinal(true);
        session.setPartialCount(2);
        return DedupResultEvent.newBuilder().setFileId("f-1").setSegment(0).setRecordIndex(3)
                .setOutcome(DedupOutcome.PASS).setRecord(UsageRecordMapper.toAvro(session)).build();
    }

    static DedupMarkEvent marks() {
        return DedupMarkEvent.newBuilder().setFileId("f-1").setSegment(0).setRecordIndexes(List.of(0, 3)).build();
    }

    static DedupFileEvent files() {
        return DedupFileEvent.newBuilder().setFileId("f-1").setSourceStream("PGW_SG").setSourceFile("PGW_1.csv")
                .setSegment(1).setStatus(DedupStatus.COMMITTED).setResultCount(0).setMarked(List.of(true, false)).build();
    }

    static SpecificRecord sample(String topic) {
        return switch (topic) {
            case UmsTopics.USAGE_NORMALIZED -> normalized();
            case UmsTopics.USAGE_DEDUPED -> deduped();
            case UmsTopics.USAGE_DEDUP_MARKS -> marks();
            default -> files();
        };
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    static UmsWireCodec codec(String topic) {
        return switch (topic) {
            case UmsTopics.USAGE_NORMALIZED -> UmsWireCodec.USAGE_NORMALIZED;
            case UmsTopics.USAGE_DEDUPED -> UmsWireCodec.USAGE_DEDUPED;
            case UmsTopics.USAGE_DEDUP_MARKS -> UmsWireCodec.USAGE_DEDUP_MARKS;
            default -> UmsWireCodec.USAGE_DEDUP_FILES;
        };
    }

    @ParameterizedTest
    @CsvSource({"usage.normalized", "usage.deduped", "usage.dedup.marks", "usage.dedup.files"})
    @SuppressWarnings("unchecked")
    public void v1BytesAreStable(String topic) throws Exception {
        byte[] now = codec(topic).encode(sample(topic));
        if (Boolean.getBoolean("ums.wire.write")) {
            Files.write(Path.of("src/test/resources/wire/" + topic + "-v1.bin"), now);
        }
        byte[] v1 = resource("/wire/" + topic + "-v1.bin");
        assertArrayEquals(v1, now, "encoding of " + topic + " changed");
        assertEquals(sample(topic), codec(topic).decode(v1));
        assertEquals(topic + "/v1", codec(topic).schemaHeader());
        assertEquals(topic, codec(topic).topic());
    }

    @Test
    public void defaultsOfOptionalFields() {
        DedupResultEvent dup = DedupResultEvent.newBuilder().setFileId("f").setSegment(0).setRecordIndex(0)
                .setOutcome(DedupOutcome.DUPLICATE).build();
        assertNull(dup.getRecord());
        assertEquals(dup, UmsWireCodec.USAGE_DEDUPED.decode(UmsWireCodec.USAGE_DEDUPED.encode(dup)));
        DedupFileEvent open = DedupFileEvent.newBuilder().setFileId("f").setSourceStream("S").setSourceFile("x")
                .setSegment(0).setStatus(DedupStatus.OPEN).setResultCount(2).build();
        assertTrue(open.getMarked().isEmpty());
        assertNull(open.getError());
    }

    @Test
    public void sessionRecordKeepsTheLongVolume() {
        // RA-2024-031: aggregated sessions over 2 GB cross the wire unchanged
        UsageRecord back = UsageRecordMapper.fromAvro(UmsWireCodec.USAGE_DEDUPED.decode(
                UmsWireCodec.USAGE_DEDUPED.encode(deduped())).getRecord());
        assertEquals(2516582400L, back.getVolumeBytes());
        assertEquals(2, back.getPartialCount());
    }

    @Test
    public void topicsDoNotReadEachOther() {
        byte[] m = UmsWireCodec.USAGE_DEDUP_MARKS.encode(marks());
        assertThrows(UncheckedIOException.class, () -> UmsWireCodec.USAGE_DEDUP_FILES.decode(m));
        assertThrows(UncheckedIOException.class, () -> UmsWireCodec.USAGE_NORMALIZED.decode(
                UmsWireCodec.USAGE_RAW.encode(WireContractTest.sampleRaw())));
    }

    private static byte[] resource(String name) throws Exception {
        try (InputStream in = DedupWireContractTest.class.getResourceAsStream(name)) {
            if (in == null) {
                throw new IllegalStateException("missing " + name);
            }
            return in.readAllBytes();
        }
    }
}
