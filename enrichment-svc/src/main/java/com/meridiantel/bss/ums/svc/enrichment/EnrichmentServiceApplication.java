package com.meridiantel.bss.ums.svc.enrichment;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * enrichment-svc: the UMS enrich stage. Batches on usage.enrich are enriched with subscriber,
 * roaming partner and rating zone reference data and published to usage.enriched, usage.rejected
 * (R10 / R20) and usage.enriched.batches.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class EnrichmentServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(EnrichmentServiceApplication.class, args);
    }
}
