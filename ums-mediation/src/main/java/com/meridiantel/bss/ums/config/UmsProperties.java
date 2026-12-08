package com.meridiantel.bss.ums.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/**
 * Typed {@code ums.*} settings from ums.properties. The dynamic {@code stream.<NAME>.*} keys are
 * read through the {@code Environment} by {@code StreamConfigLoader}.
 */
@Validated
@ConfigurationProperties(prefix = "ums")
public record UmsProperties(
        @NotBlank String dataDir,
        @Valid @NotNull Archive archive,
        @Valid @NotNull Ref ref,
        @Valid @NotNull Tariff tariff,
        @Valid @NotNull Filter filter,
        @Valid Decode decode,
        @Valid Fraud fraud) {

    public record Archive(boolean enabled) {
    }

    public record Ref(@NotBlank String subscribers, @NotBlank String ratingZones, @NotBlank String roamingPartners) {
    }

    public record Tariff(@Min(0) @Max(23) int peakStart, @Min(0) @Max(24) int peakEnd) {
    }

    public record Filter(String testMsisdns) {
    }

    public enum DecodeMode { LOCAL, KAFKA }

    /**
     * @param mode    LOCAL: decode in-process; KAFKA: hand files to decoder-svc, read usage.raw/rejected/files
     * @param inbox   decoder-svc hand-off directory (shared with decoder-svc)
     * @param timeout how long to wait for decoder-svc per file
     */
    public record Decode(@NotNull DecodeMode mode, @NotBlank String inbox, @NotNull java.time.Duration timeout,
            @Valid @NotNull Kafka kafka) {
    }

    public record Kafka(@NotBlank String bootstrapServers) {
    }

    public enum FraudMode { LOCAL, KAFKA }

    /**
     * @param mode    LOCAL: FraudRule in-process; KAFKA: screen in fraud-svc (usage.fraud.candidates / usage.fraud)
     * @param timeout how long to wait for fraud-svc's verdicts per file
     */
    public record Fraud(@NotNull FraudMode mode, @NotNull java.time.Duration timeout, @Valid @NotNull Kafka kafka) {
    }
}
