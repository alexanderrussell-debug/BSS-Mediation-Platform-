package com.meridiantel.bss.ums.svc.enrichment;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * @param ref              reference data files (same format as ums.ref.* of ums-mediation)
 * @param tariff           peak hours (same as ums.tariff.*)
 * @param topicPartitions  partitions of the enrichment topics when this service creates them
 * @param topicReplicas    replication factor of those topics
 */
@Validated
@ConfigurationProperties(prefix = "enrichment")
public record EnrichmentProperties(
        @Valid @NotNull Ref ref,
        @Valid @NotNull Tariff tariff,
        @DefaultValue("3") @Min(1) int topicPartitions,
        @DefaultValue("1") @Min(1) short topicReplicas) {

    public record Ref(@NotBlank String subscribers, @NotBlank String ratingZones, @NotBlank String roamingPartners) {
    }

    public record Tariff(@Min(0) @Max(24) int peakStart, @Min(0) @Max(24) int peakEnd) {
    }
}
