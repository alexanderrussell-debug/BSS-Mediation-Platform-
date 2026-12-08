package com.meridiantel.bss.ums.svc.fraud;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * fraud-svc: the UMS fraud stage. Screens the enriched records on usage.fraud.candidates with
 * FraudRule and publishes one verdict per record (with its FMS feed line when suspicious) to usage.fraud.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class FraudServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(FraudServiceApplication.class, args);
    }
}
