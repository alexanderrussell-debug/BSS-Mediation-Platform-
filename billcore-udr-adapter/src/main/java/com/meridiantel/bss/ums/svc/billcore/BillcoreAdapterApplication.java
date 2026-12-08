package com.meridiantel.bss.ums.svc.billcore;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * billcore-udr-adapter: the UMS BillCore UDR v2 distribution stage. Consumes postpaid records from
 * {@code usage.billing} / {@code usage.billing.files}, writes fixed-width ISO-8859-1 UDR v2 files
 * with per-stream file sequences, and publishes {@code usage.billcore.files}.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class BillcoreAdapterApplication {

    public static void main(String[] args) {
        SpringApplication.run(BillcoreAdapterApplication.class, args);
    }
}
