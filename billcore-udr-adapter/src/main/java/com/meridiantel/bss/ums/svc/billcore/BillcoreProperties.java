package com.meridiantel.bss.ums.svc.billcore;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

/**
 * @param outputDir       directory where {@code UDR_<stream>_<ts>_<seq>.dat} files are written
 * @param stateDir        directory holding per-stream {@code seq_<stream>.txt} sequence files
 * @param consumerGroup   Kafka consumer group id
 * @param pollTimeoutMs   Kafka consumer poll timeout in milliseconds
 * @param topicPartitions partitions of the billing topics when this service creates them
 * @param topicReplicas   replication factor of those topics
 */
@Validated
@ConfigurationProperties(prefix = "billcore")
public record BillcoreProperties(
        @NotBlank String outputDir,
        @NotBlank String stateDir,
        @DefaultValue("billcore-udr-adapter") @NotBlank String consumerGroup,
        @DefaultValue("200") @Min(10) long pollTimeoutMs,
        @DefaultValue("3") @Min(1) int topicPartitions,
        @DefaultValue("1") @Min(1) short topicReplicas) {
}
