package com.meridiantel.bss.ums.svc.decoder;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * decoder-svc: the UMS decode stage. Collector hand-offs in {@code decoder.inbox} are decoded and
 * published to usage.raw, usage.rejected (R00) and usage.files.
 */
@SpringBootApplication
@EnableScheduling
@ConfigurationPropertiesScan
public class DecoderServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(DecoderServiceApplication.class, args);
    }
}
