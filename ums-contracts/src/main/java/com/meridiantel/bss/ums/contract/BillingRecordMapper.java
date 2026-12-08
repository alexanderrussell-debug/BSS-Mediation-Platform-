package com.meridiantel.bss.ums.contract;

import java.time.Instant;
import java.util.Date;

import com.meridiantel.bss.ums.avro.BillingRecordData;
import com.meridiantel.bss.ums.core.UsageRecord;

/** {@link UsageRecord} &lt;-&gt; {@link BillingRecordData}. Every BillCore UDR v2 field round-trips. */
public final class BillingRecordMapper {

    private BillingRecordMapper() {
    }

    public static BillingRecordData toAvro(UsageRecord u) {
        return BillingRecordData.newBuilder()
                .setSourceStream(u.getSourceStream())
                .setSourceFile(u.getSourceFile())
                .setSourcePosition(u.getSourcePosition())
                .setRecordType(u.getRecordType())
                .setAccountNo(u.getAccountNo())
                .setServedMsisdn(u.getServedMsisdn())
                .setOtherParty(u.getOtherParty())
                .setStartTime(u.getStartTime() == null ? null : Instant.ofEpochMilli(u.getStartTime().getTime()))
                .setDurationSec(u.getDurationSec())
                .setVolumeBytes(u.getVolumeBytes())
                .setZone(u.getZone())
                .setRoaming(u.isRoaming())
                .setRoamingPartner(u.getRoamingPartner())
                .setTariffBand(u.getTariffBand())
                .setRatePlan(u.getRatePlan())
                .setPaymentType(u.getPaymentType())
                .build();
    }

    public static UsageRecord fromAvro(BillingRecordData d) {
        UsageRecord u = new UsageRecord();
        u.setSourceStream(d.getSourceStream());
        u.setSourceFile(d.getSourceFile());
        u.setSourcePosition(d.getSourcePosition());
        u.setRecordType(d.getRecordType());
        u.setAccountNo(d.getAccountNo());
        u.setServedMsisdn(d.getServedMsisdn());
        u.setOtherParty(d.getOtherParty());
        u.setStartTime(d.getStartTime() == null ? null : new Date(d.getStartTime().toEpochMilli()));
        u.setDurationSec(d.getDurationSec());
        u.setVolumeBytes(d.getVolumeBytes());
        u.setZone(d.getZone());
        u.setRoaming(d.getRoaming());
        u.setRoamingPartner(d.getRoamingPartner());
        u.setTariffBand(d.getTariffBand());
        u.setRatePlan(d.getRatePlan());
        u.setPaymentType(d.getPaymentType());
        return u;
    }
}
