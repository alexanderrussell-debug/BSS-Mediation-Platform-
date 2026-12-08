package com.meridiantel.bss.ums.svc.dedup;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * dedup-aggregation-svc: the UMS dedup + aggregate stage. Files arrive on usage.normalized, their
 * outcome goes to usage.deduped / usage.dedup.files, and usage.dedup.marks registers the records
 * that survived enrichment.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class DedupAggregationServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(DedupAggregationServiceApplication.class, args);
    }
}
