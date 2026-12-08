package com.meridiantel.bss.ums.contract;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.Date;

import org.junit.jupiter.api.Test;

import com.meridiantel.bss.ums.avro.BillcoreFileEvent;
import com.meridiantel.bss.ums.avro.BillcoreStatus;
import com.meridiantel.bss.ums.avro.BillingFileEvent;
import com.meridiantel.bss.ums.avro.DecodeStatus;
import com.meridiantel.bss.ums.avro.DecodedFileEvent;
import com.meridiantel.bss.ums.avro.UsageBillingEvent;
import com.meridiantel.bss.ums.avro.UsageRawEvent;
import com.meridiantel.bss.ums.avro.UsageRejectedEvent;
import com.meridiantel.bss.ums.core.UsageRecord;

/**
 * Wire contract: the bytes in src/test/resources/wire/*.bin were written by the v1 producer and
 * must stay readable by every later consumer; encoding the same event today must give the same
 * bytes (header C3 01 + v1 fingerprint + body).
 */
public class WireContractTest {

    static UsageRecord sampleRecord() {
        UsageRecord u = new UsageRecord();
        u.setSourceStream("MSC_ID");
        u.setSourceFile("CDR_MSC_MKS01_20250614_0001.ber");
        u.setSourcePosition(3);
        u.setRawData("a0 81 ...");
        u.setRecordType("VMO");
        u.setServedMsisdn("6281100000003");
        u.setServedInternational(true);
        u.setServedImsi("510100000000003");
        u.setOtherParty("081200000003");
        u.setStartTime(new Date(1749875000000L));
        u.setDurationSec(185);
        u.setVolumeBytes(2516582400L);
        u.setNodeId("MKS01");
        u.setServingMccMnc("51010");
        u.setCauseCode(16);
        u.setChargingId("10002");
        u.setPartialSeq(2);
        u.setPartialFinal(false);
        u.setPartialCount(3);
        u.setApn("internet");
        u.setRatType("6");
        u.setSmsStatus("DELIVRD");
        u.setSmsSegments(2);
        u.getExtra().put("SEQ", "42");
        u.getExtra().put("ENC", "Café");
        return u;
    }

    static UsageRawEvent sampleRaw() {
        return UsageRawEvent.newBuilder().setHandoffId("h-1").setRecordIndex(2).setFileRecordCount(5)
                .setRecord(UsageRecordMapper.toAvro(sampleRecord())).build();
    }

    static UsageRecord sampleBillingRecord() {
        UsageRecord u = new UsageRecord();
        u.setSourceStream("PGW_SG");
        u.setSourceFile("PGW_SG01_202506141000_0001.csv");
        u.setSourcePosition(6);
        u.setRecordType("GPR");
        u.setAccountNo("SG10000005");
        u.setServedMsisdn("6591000005");
        u.setOtherParty("");
        u.setStartTime(new Date(1749868380000L));
        u.setDurationSec(540);
        u.setVolumeBytes(629145600L);
        u.setZone("DATA_ROAM");
        u.setRoaming(true);
        u.setRoamingPartner("PARTNER-KR1");
        u.setTariffBand("PEAK");
        u.setRatePlan("POST5G_XL");
        u.setPaymentType("POSTPAID");
        return u;
    }

    static UsageBillingEvent sampleBilling() {
        return UsageBillingEvent.newBuilder().setHandoffId("h-bill-1").setRecordIndex(1).setFileRecordCount(2)
                .setRecord(BillingRecordMapper.toAvro(sampleBillingRecord())).build();
    }

    @Test
    public void mapperRoundTripsEveryField() {
        UsageRecord u = sampleRecord();
        UsageRecord back = UsageRecordMapper.fromAvro(UsageRecordMapper.toAvro(u));
        assertEquals(UsageRecordMapper.toAvro(u), UsageRecordMapper.toAvro(back));
        assertEquals(u.toString(), back.toString());
        assertEquals(u.getExtra(), back.getExtra());
        assertEquals(u.getStartTime(), back.getStartTime());
    }

    @Test
    public void mapperKeepsDefaultsAndNulls() {
        UsageRecord u = new UsageRecord();
        u.setSourceStream("PGW_SG");
        u.setSourceFile("PGW_1.csv");
        UsageRecord back = UsageRecordMapper.fromAvro(UsageRecordMapper.toAvro(u));
        assertNull(back.getStartTime());
        assertNull(back.getRecordType());
        assertTrue(back.isPartialFinal());
        assertEquals(1, back.getPartialCount());
        assertTrue(back.getExtra().isEmpty());
    }

    @Test
    public void usageRawV1BytesAreStable() throws Exception {
        byte[] v1 = resource("/wire/usage.raw-v1.bin");
        assertArrayEquals(v1, UmsWireCodec.USAGE_RAW.encode(sampleRaw()), "encoding of usage.raw changed");
        UsageRawEvent e = UmsWireCodec.USAGE_RAW.decode(v1);
        assertEquals(sampleRaw(), e);
        assertEquals("0715f12994fc2448", reverseFingerprint(v1), "usage.raw v1 fingerprint");
    }

    @Test
    public void rejectedAndFilesRoundTrip() {
        UsageRejectedEvent r = UsageRejectedEvent.newBuilder().setHandoffId("h-1").setRecordIndex(0)
                .setFileRecordCount(1).setReason("Decode error: Expected 7 fields, got 6")
                .setRecord(UsageRecordMapper.toAvro(sampleRecord())).build();
        assertEquals("R00", r.getReasonCode());
        assertEquals(r, UmsWireCodec.USAGE_REJECTED.decode(UmsWireCodec.USAGE_REJECTED.encode(r)));
        DecodedFileEvent f = DecodedFileEvent.newBuilder().setHandoffId("h-1").setSourceStream("SMSC_SG")
                .setSourceFile("SMSC_1.txt").setStatus(DecodeStatus.FAILED).setError("boom")
                .setRecordCount(0).setRejectedCount(0).build();
        assertEquals(f, UmsWireCodec.USAGE_FILES.decode(UmsWireCodec.USAGE_FILES.encode(f)));
        assertEquals("usage.files/v1", UmsWireCodec.USAGE_FILES.schemaHeader());
    }

    @Test
    public void unknownWriterSchemaIsRejected() {
        byte[] other = UmsWireCodec.USAGE_FILES.encode(DecodedFileEvent.newBuilder().setHandoffId("h")
                .setSourceStream("S").setSourceFile("f").setStatus(DecodeStatus.DECODED)
                .setRecordCount(0).setRejectedCount(0).build());
        assertThrows(UncheckedIOException.class, () -> UmsWireCodec.USAGE_RAW.decode(other));
        assertThrows(UncheckedIOException.class, () -> UmsWireCodec.USAGE_RAW.decode(new byte[] {1, 2, 3}));
        assertThrows(UncheckedIOException.class, () -> UmsWireCodec.USAGE_BILLING.decode(other));
    }

    @Test
    public void billingMapperRoundTripsEveryField() {
        UsageRecord u = sampleBillingRecord();
        UsageRecord back = BillingRecordMapper.fromAvro(BillingRecordMapper.toAvro(u));
        assertEquals(BillingRecordMapper.toAvro(u), BillingRecordMapper.toAvro(back));
        assertEquals(u.getAccountNo(), back.getAccountNo());
        assertEquals(u.getZone(), back.getZone());
        assertEquals(u.isRoaming(), back.isRoaming());
        assertEquals(u.getRoamingPartner(), back.getRoamingPartner());
        assertEquals(u.getTariffBand(), back.getTariffBand());
        assertEquals(u.getRatePlan(), back.getRatePlan());
        assertEquals(u.getPaymentType(), back.getPaymentType());
        assertEquals(u.getStartTime(), back.getStartTime());
    }

    @Test
    public void usageBillingV1BytesAreStable() throws Exception {
        byte[] v1 = resource("/wire/usage.billing-v1.bin");
        assertArrayEquals(v1, UmsWireCodec.USAGE_BILLING.encode(sampleBilling()), "encoding of usage.billing changed");
        UsageBillingEvent e = UmsWireCodec.USAGE_BILLING.decode(v1);
        assertEquals(sampleBilling(), e);
        assertEquals("a7245968a1cf93c9", reverseFingerprint(v1), "usage.billing v1 fingerprint");
    }

    @Test
    public void billingAndBillcoreFilesRoundTrip() {
        BillingFileEvent bf = BillingFileEvent.newBuilder().setHandoffId("h-bill-1").setSourceStream("PGW_SG")
                .setSourceFile("PGW_SG01_202506141000_0001.csv").setTimezone("Asia/Singapore").setRecordCount(2)
                .build();
        assertEquals(bf, UmsWireCodec.USAGE_BILLING_FILES.decode(UmsWireCodec.USAGE_BILLING_FILES.encode(bf)));
        assertEquals("usage.billing.files/v1", UmsWireCodec.USAGE_BILLING_FILES.schemaHeader());

        BillcoreFileEvent cf = BillcoreFileEvent.newBuilder().setHandoffId("h-bill-1").setSourceStream("PGW_SG")
                .setSourceFile("PGW_SG01_202506141000_0001.csv").setFileSeq(1L)
                .setOutputFile("UDR_PGW_SG_20250615100000_1.dat").setRecordCount(2)
                .setStatus(BillcoreStatus.WRITTEN).build();
        assertEquals(cf, UmsWireCodec.USAGE_BILLCORE_FILES.decode(UmsWireCodec.USAGE_BILLCORE_FILES.encode(cf)));
        assertEquals("usage.billcore.files/v1", UmsWireCodec.USAGE_BILLCORE_FILES.schemaHeader());
    }

    /** single-object encoding stores the fingerprint little-endian after the C3 01 marker */
    private static String reverseFingerprint(byte[] b) {
        assertEquals((byte) 0xC3, b[0]);
        assertEquals((byte) 0x01, b[1]);
        StringBuilder sb = new StringBuilder();
        for (int i = 9; i >= 2; i--) {
            sb.append(String.format("%02x", b[i]));
        }
        return sb.toString();
    }

    private static byte[] resource(String name) throws Exception {
        try (InputStream in = WireContractTest.class.getResourceAsStream(name)) {
            if (in == null) {
                throw new IllegalStateException("missing " + name);
            }
            return in.readAllBytes();
        }
    }
}
