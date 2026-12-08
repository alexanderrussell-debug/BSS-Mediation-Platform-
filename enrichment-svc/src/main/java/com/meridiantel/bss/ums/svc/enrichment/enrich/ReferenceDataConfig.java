package com.meridiantel.bss.ums.svc.enrichment.enrich;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.meridiantel.bss.ums.process.RecordEnricher;
import com.meridiantel.bss.ums.reference.RatingZoneTable;
import com.meridiantel.bss.ums.reference.RoamingPartnerTable;
import com.meridiantel.bss.ums.reference.SubscriberCache;
import com.meridiantel.bss.ums.svc.enrichment.EnrichmentProperties;

/** Reference data loaded once at startup, as in ums-mediation (UmsConfig). */
@Configuration
public class ReferenceDataConfig {

    @Bean(initMethod = "load")
    public SubscriberCache subscriberCache(EnrichmentProperties p) {
        SubscriberCache c = new SubscriberCache();
        c.setFile(p.ref().subscribers());
        return c;
    }

    @Bean(initMethod = "load")
    public RatingZoneTable ratingZoneTable(EnrichmentProperties p) {
        RatingZoneTable t = new RatingZoneTable();
        t.setFile(p.ref().ratingZones());
        return t;
    }

    @Bean(initMethod = "load")
    public RoamingPartnerTable roamingPartnerTable(EnrichmentProperties p) {
        RoamingPartnerTable t = new RoamingPartnerTable();
        t.setFile(p.ref().roamingPartners());
        return t;
    }

    @Bean
    public RecordEnricher recordEnricher(EnrichmentProperties p, SubscriberCache subscribers, RatingZoneTable zones,
            RoamingPartnerTable partners) {
        RecordEnricher e = new RecordEnricher();
        e.setSubscriberCache(subscribers);
        e.setRatingZoneTable(zones);
        e.setRoamingPartnerTable(partners);
        e.setPeakStartHour(p.tariff().peakStart());
        e.setPeakEndHour(p.tariff().peakEnd());
        return e;
    }
}
