package com.meridiantel.bss.ums.svc.dedup;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/**
 * @param stateDir         dedup.ser, pending.ser and dedup-journal.ser (versioned UMSSTATE files)
 * @param openFileTimeout  a file whose segment is not marked within this time is rolled back and FAILED
 * @param journalEntries   finished files remembered in the journal (replayed results, crash recovery)
 * @param pollTimeout      Kafka poll timeout of the processing loop
 * @param topicPartitions  partitions of the dedup topics when this service creates them
 * @param topicReplicas    replication factor of those topics
 */
@Validated
@ConfigurationProperties(prefix = "dedup")
public record DedupProperties(
        @NotBlank String stateDir,
        @DefaultValue("30s") @NotNull Duration openFileTimeout,
        @DefaultValue("64") @Min(1) int journalEntries,
        @DefaultValue("200ms") @NotNull Duration pollTimeout,
        @DefaultValue("3") @Min(1) int topicPartitions,
        @DefaultValue("1") @Min(1) short topicReplicas) {
}
