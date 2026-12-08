package com.meridiantel.bss.ums.contract;

import com.meridiantel.bss.ums.avro.Enrichment;
import com.meridiantel.bss.ums.core.UsageRecord;

/** The fields {@code RecordEnricher} sets on a {@link UsageRecord} &lt;-&gt; {@link Enrichment}. */
public final class EnrichmentMapper {

    private EnrichmentMapper() {
    }

    public static Enrichment toAvro(UsageRecord u) {
        return Enrichment.newBuilder()
                .setAccountNo(u.getAccountNo())
                .setRatePlan(u.getRatePlan())
                .setPaymentType(u.getPaymentType())
                .setRoaming(u.isRoaming())
                .setRoamingPartner(u.getRoamingPartner())
                .setZone(u.getZone())
                .setTariffBand(u.getTariffBand())
                .build();
    }

    /** Sets the enrichment fields on {@code u}; every other field is left as it is. */
    public static void apply(Enrichment e, UsageRecord u) {
        u.setAccountNo(e.getAccountNo());
        u.setRatePlan(e.getRatePlan());
        u.setPaymentType(e.getPaymentType());
        u.setRoaming(e.getRoaming());
        u.setRoamingPartner(e.getRoamingPartner());
        u.setZone(e.getZone());
        u.setTariffBand(e.getTariffBand());
    }
}
