package com.meridiantel.bss.ums.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.UncheckedIOException;
import java.util.List;

import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.avro.SchemaCompatibility.SchemaCompatibilityType;
import org.apache.avro.SchemaNormalization;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import com.meridiantel.bss.ums.avro.EnrichRequestEvent;
import com.meridiantel.bss.ums.avro.EnrichStatus;
import com.meridiantel.bss.ums.avro.EnrichedBatchEvent;
import com.meridiantel.bss.ums.avro.EnrichedRecordEvent;
import com.meridiantel.bss.ums.avro.Enrichment;
import com.meridiantel.bss.ums.avro.UsageRejectedEvent;
import com.meridiantel.bss.ums.core.UsageRecord;

/**
 * Schema and wire contract of the enrichment topics (usage.enrich, usage.enriched,
 * usage.enriched.batches; R10 / R20 rejects reuse usage.rejected v1). Same rules as
 * {@link SchemaContractTest}: released versions are frozen, the generated class is the latest
 * version, and all versions are mutually compatible.
 */
public class EnrichmentContractTest {

    @ParameterizedTest
    @CsvSource({
        "usage.enrich,           1, 9ef705cc04ab7666",
        "usage.enriched,         1, 6e880b474b1ecbc1",
        "usage.enriched.batches, 1, 183d9e3d26b0ccc0",
    })
    public void releasedVersionIsFrozen(String topic, int version, String fingerprint) {
        Schema s = SchemaVersions.load(topic, version);
        assertEquals(fingerprint, String.format("%016x", SchemaNormalization.parsingFingerprint64(s)),
                topic + " v" + version + " was edited after release - add a new version instead");
    }

    @ParameterizedTest
    @CsvSource({"usage.enrich", "usage.enriched", "usage.enriched.batches"})
    public void generatedClassIsLatestVersion(String topic) {
        Schema current = switch (topic) {
            case UmsTopics.USAGE_ENRICH -> EnrichRequestEvent.getClassSchema();
            case UmsTopics.USAGE_ENRICHED -> EnrichedRecordEvent.getClassSchema();
            default -> EnrichedBatchEvent.getClassSchema();
        };
        List<Schema> released = SchemaVersions.released(topic);
        assertEquals(SchemaNormalization.toParsingForm(released.get(released.size() - 1)),
                SchemaNormalization.toParsingForm(current),
                topic + ": src/main/avro differs from the latest released schema - release it as a new version");
    }

    @ParameterizedTest
    @CsvSource({"usage.enrich", "usage.enriched", "usage.enriched.batches"})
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

    @Test
    public void eventsRoundTrip() {
        UsageRecord u = WireContractTest.sampleRecord();
        EnrichRequestEvent req = EnrichRequestEvent.newBuilder().setBatchId("b-1").setSourceStream("MSC_ID")
                .setSourceFile(u.getSourceFile()).setTimezone("Asia/Makassar")
                .setRecords(List.of(UsageRecordMapper.toAvro(u), UsageRecordMapper.toAvro(u))).build();
        assertEquals(req, UmsWireCodec.USAGE_ENRICH.decode(UmsWireCodec.USAGE_ENRICH.encode(req)));
        assertEquals("usage.enrich/v1", UmsWireCodec.USAGE_ENRICH.schemaHeader());

        u.setAccountNo("ACC-3");
        u.setRatePlan("PRE_BASIC");
        u.setPaymentType("PREPAID");
        u.setRoaming(true);
        u.setRoamingPartner("Telkomsel");
        u.setZone("NATIONAL");
        u.setTariffBand("PEAK");
        EnrichedRecordEvent out = EnrichedRecordEvent.newBuilder().setBatchId("b-1").setRecordIndex(1)
                .setBatchRecordCount(2).setRecord(UsageRecordMapper.toAvro(u))
                .setEnrichment(EnrichmentMapper.toAvro(u)).build();
        EnrichedRecordEvent back = UmsWireCodec.USAGE_ENRICHED.decode(UmsWireCodec.USAGE_ENRICHED.encode(out));
        assertEquals(out, back);
        UsageRecord target = UsageRecordMapper.fromAvro(back.getRecord());
        EnrichmentMapper.apply(back.getEnrichment(), target);
        assertEquals(u.toString(), target.toString());
        assertEquals(u.isRoaming(), target.isRoaming());
        assertEquals(u.getRoamingPartner(), target.getRoamingPartner());
        assertEquals(u.getAccountNo(), target.getAccountNo());

        EnrichedBatchEvent done = EnrichedBatchEvent.newBuilder().setBatchId("b-1").setSourceStream("MSC_ID")
                .setSourceFile(u.getSourceFile()).setStatus(EnrichStatus.ENRICHED).setRecordCount(1)
                .setRejectedCount(1).build();
        assertEquals(done, UmsWireCodec.USAGE_ENRICHED_BATCHES.decode(UmsWireCodec.USAGE_ENRICHED_BATCHES.encode(done)));
        assertNull(done.getError());
    }

    @Test
    public void emptyEnrichmentKeepsDefaults() {
        Enrichment e = EnrichmentMapper.toAvro(new UsageRecord());
        assertNull(e.getAccountNo());
        assertNull(e.getZone());
        assertFalse(e.getRoaming());
    }

    /** R10 / R20 travel on usage.rejected v1 unchanged: the reason code and text are carried as is. */
    @Test
    public void enrichmentRejectsFitUsageRejectedV1() {
        UsageRejectedEvent r = UsageRejectedEvent.newBuilder().setHandoffId("b-1").setRecordIndex(0)
                .setFileRecordCount(2).setReasonCode("R20").setReason("No rating zone for 999123")
                .setRecord(UsageRecordMapper.toAvro(WireContractTest.sampleRecord())).build();
        UsageRejectedEvent back = UmsWireCodec.USAGE_REJECTED.decode(UmsWireCodec.USAGE_REJECTED.encode(r));
        assertEquals("R20", back.getReasonCode());
        assertEquals("No rating zone for 999123", back.getReason());
        assertEquals("usage.rejected/v1", UmsWireCodec.USAGE_REJECTED.schemaHeader());
    }

    @Test
    public void topicsDoNotAcceptEachOthersValues() {
        byte[] batch = UmsWireCodec.USAGE_ENRICHED_BATCHES.encode(EnrichedBatchEvent.newBuilder().setBatchId("b")
                .setSourceStream("S").setSourceFile("f").setStatus(EnrichStatus.FAILED).setError("boom")
                .setRecordCount(0).setRejectedCount(0).build());
        assertThrows(UncheckedIOException.class, () -> UmsWireCodec.USAGE_ENRICHED.decode(batch));
        assertThrows(UncheckedIOException.class, () -> UmsWireCodec.USAGE_ENRICH.decode(batch));
    }
}
