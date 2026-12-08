package com.meridiantel.bss.ums.contract;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.InputStream;
import java.io.UncheckedIOException;

import org.junit.jupiter.api.Test;

import com.meridiantel.bss.ums.avro.FraudCandidateEvent;
import com.meridiantel.bss.ums.avro.FraudFileEvent;
import com.meridiantel.bss.ums.avro.FraudVerdictEvent;
import com.meridiantel.bss.ums.avro.ScreeningStatus;
import com.meridiantel.bss.ums.core.UsageRecord;

/**
 * Wire contract of the fraud-svc topics: src/test/resources/wire/usage.fraud*-v1.bin were written
 * by the v1 producers and must stay readable by every later consumer.
 */
public class FraudWireContractTest {

    static UsageRecord sampleEnriched() {
        UsageRecord u = WireContractTest.sampleRecord();
        u.setAccountNo("ACC0000003");
        u.setRatePlan("POST_BIZ");
        u.setPaymentType("POSTPAID");
        u.setZone("INTL_ROW");
        u.setTariffBand("B4");
        u.setRoaming(true);
        u.setRoamingPartner("Telkomsel");
        return u;
    }

    static FraudCandidateEvent sampleCandidate() {
        return FraudCandidateMapper.toAvro("s-1", 2, 5, sampleEnriched());
    }

    static FraudVerdictEvent sampleVerdict() {
        return FraudVerdictEvent.newBuilder().setScreeningId("s-1").setRecordIndex(2).setFileRecordCount(5)
                .setSourceStream("MSC_ID").setSourceFile("CDR_MSC_MKS01_20250614_0001.ber").setSuspicious(true)
                .setFmsRecord("6281100000003;ACC0000003;VMO;081200000003;20250614042320;185;2516582400;INTL_ROW;Telkomsel")
                .build();
    }

    static FraudFileEvent sampleFailedFile() {
        return FraudFileEvent.newBuilder().setScreeningId("s-1").setSourceStream("MSC_ID")
                .setSourceFile("CDR_MSC_MKS01_20250614_0001.ber").setStatus(ScreeningStatus.FAILED)
                .setError("candidate 2 of 5 cannot be decoded: unknown schema fingerprint").setFileRecordCount(5).build();
    }

    @Test
    public void candidateMapperRoundTripsDecodedAndEnrichedFields() {
        UsageRecord u = sampleEnriched();
        FraudCandidateEvent c = sampleCandidate();
        assertEquals(UsageRecordMapper.toAvro(u), c.getRecord());
        UsageRecord back = FraudCandidateMapper.fromAvro(c);
        assertEquals(u.toString(), back.toString());
        assertEquals(u.getAccountNo(), back.getAccountNo());
        assertEquals(u.getRatePlan(), back.getRatePlan());
        assertEquals(u.getPaymentType(), back.getPaymentType());
        assertEquals(u.getZone(), back.getZone());
        assertEquals(u.getTariffBand(), back.getTariffBand());
        assertEquals(u.isRoaming(), back.isRoaming());
        assertEquals(u.getRoamingPartner(), back.getRoamingPartner());
        assertEquals(c, FraudCandidateMapper.toAvro("s-1", 2, 5, back));
    }

    @Test
    public void candidateMapperKeepsNulls() {
        UsageRecord u = new UsageRecord();
        u.setSourceStream("PGW_SG");
        u.setSourceFile("PGW_1.csv");
        UsageRecord back = FraudCandidateMapper.fromAvro(FraudCandidateMapper.toAvro("s", 0, 1, u));
        assertNull(back.getAccountNo());
        assertNull(back.getZone());
        assertNull(back.getRoamingPartner());
        assertFalse(back.isRoaming());
    }

    @Test
    public void candidateV1BytesAreStable() throws Exception {
        byte[] v1 = resource("/wire/usage.fraud.candidates-v1.bin");
        assertArrayEquals(v1, UmsWireCodec.USAGE_FRAUD_CANDIDATES.encode(sampleCandidate()),
                "encoding of usage.fraud.candidates changed");
        assertEquals(sampleCandidate(), UmsWireCodec.USAGE_FRAUD_CANDIDATES.decode(v1));
        assertEquals("usage.fraud.candidates/v1", UmsWireCodec.USAGE_FRAUD_CANDIDATES.schemaHeader());
    }

    @Test
    public void verdictV1BytesAreStable() throws Exception {
        byte[] v1 = resource("/wire/usage.fraud-v1.bin");
        assertArrayEquals(v1, UmsWireCodec.USAGE_FRAUD.encode(sampleVerdict()), "encoding of usage.fraud changed");
        assertEquals(sampleVerdict(), UmsWireCodec.USAGE_FRAUD.decode(v1));
        assertEquals("usage.fraud/v1", UmsWireCodec.USAGE_FRAUD.schemaHeader());
        FraudVerdictEvent clean = FraudVerdictEvent.newBuilder(sampleVerdict()).setSuspicious(false).setFmsRecord(null).build();
        assertEquals(clean, UmsWireCodec.USAGE_FRAUD.decode(UmsWireCodec.USAGE_FRAUD.encode(clean)));
    }

    @Test
    public void fileEventV1BytesAreStable() throws Exception {
        byte[] v1 = resource("/wire/usage.fraud.files-v1.bin");
        assertArrayEquals(v1, UmsWireCodec.USAGE_FRAUD_FILES.encode(sampleFailedFile()), "encoding of usage.fraud.files changed");
        assertEquals(sampleFailedFile(), UmsWireCodec.USAGE_FRAUD_FILES.decode(v1));
        assertEquals("usage.fraud.files/v1", UmsWireCodec.USAGE_FRAUD_FILES.schemaHeader());
        FraudFileEvent screened = FraudFileEvent.newBuilder(sampleFailedFile()).setStatus(ScreeningStatus.SCREENED)
                .setError(null).build();
        assertEquals(screened, UmsWireCodec.USAGE_FRAUD_FILES.decode(UmsWireCodec.USAGE_FRAUD_FILES.encode(screened)));
        assertThrows(UncheckedIOException.class, () -> UmsWireCodec.USAGE_FRAUD.decode(v1));
    }

    @Test
    public void otherTopicsValuesAreRejected() {
        byte[] verdict = UmsWireCodec.USAGE_FRAUD.encode(sampleVerdict());
        assertThrows(UncheckedIOException.class, () -> UmsWireCodec.USAGE_FRAUD_CANDIDATES.decode(verdict));
        byte[] raw = UmsWireCodec.USAGE_RAW.encode(WireContractTest.sampleRaw());
        assertThrows(UncheckedIOException.class, () -> UmsWireCodec.USAGE_FRAUD_CANDIDATES.decode(raw));
        assertThrows(UncheckedIOException.class, () -> UmsWireCodec.USAGE_FRAUD.decode(new byte[] {1, 2, 3}));
    }

    private static byte[] resource(String name) throws Exception {
        try (InputStream in = FraudWireContractTest.class.getResourceAsStream(name)) {
            if (in == null) {
                throw new IllegalStateException("missing " + name);
            }
            return in.readAllBytes();
        }
    }
}
