package com.meridiantel.bss.ums.contract;

import com.meridiantel.bss.ums.avro.EnrichmentData;
import com.meridiantel.bss.ums.avro.FraudCandidateEvent;
import com.meridiantel.bss.ums.core.UsageRecord;

/** Enriched {@link UsageRecord} &lt;-&gt; {@link FraudCandidateEvent}: decoded fields plus the enrich-stage fields. */
public final class FraudCandidateMapper {

    private FraudCandidateMapper() {
    }

    public static FraudCandidateEvent toAvro(String screeningId, int recordIndex, int fileRecordCount, UsageRecord u) {
        return FraudCandidateEvent.newBuilder()
                .setScreeningId(screeningId)
                .setRecordIndex(recordIndex)
                .setFileRecordCount(fileRecordCount)
                .setRecord(UsageRecordMapper.toAvro(u))
                .setEnrichment(EnrichmentData.newBuilder()
                        .setAccountNo(u.getAccountNo())
                        .setRatePlan(u.getRatePlan())
                        .setPaymentType(u.getPaymentType())
                        .setZone(u.getZone())
                        .setTariffBand(u.getTariffBand())
                        .setRoaming(u.isRoaming())
                        .setRoamingPartner(u.getRoamingPartner())
                        .build())
                .build();
    }

    public static UsageRecord fromAvro(FraudCandidateEvent c) {
        UsageRecord u = UsageRecordMapper.fromAvro(c.getRecord());
        EnrichmentData e = c.getEnrichment();
        u.setAccountNo(e.getAccountNo());
        u.setRatePlan(e.getRatePlan());
        u.setPaymentType(e.getPaymentType());
        u.setZone(e.getZone());
        u.setTariffBand(e.getTariffBand());
        u.setRoaming(e.getRoaming());
        u.setRoamingPartner(e.getRoamingPartner());
        return u;
    }
}
