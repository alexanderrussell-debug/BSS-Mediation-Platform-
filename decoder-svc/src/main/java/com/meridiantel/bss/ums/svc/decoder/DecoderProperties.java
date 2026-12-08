package com.meridiantel.bss.ums.svc.decoder;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

/**
 * @param inbox            shared hand-off directory written by the collector (DecoderHandoff)
 * @param pollIntervalMs   delay between inbox scans
 * @param topicPartitions  partitions of usage.raw / usage.rejected / usage.files when this service creates them
 * @param topicReplicas    replication factor of those topics
 */
@Validated
@ConfigurationProperties(prefix = "decoder")
public record DecoderProperties(
        @NotBlank String inbox,
        @DefaultValue("500") @Min(10) long pollIntervalMs,
        @DefaultValue("3") @Min(1) int topicPartitions,
        @DefaultValue("1") @Min(1) short topicReplicas) {
}
