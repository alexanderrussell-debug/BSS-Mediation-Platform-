package com.meridiantel.bss.ums.svc.fraud;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import jakarta.validation.constraints.Min;

/**
 * @param longCallSec      FraudRule: INTL_ROW / INTL_SATELLITE / SG_PREMIUM calls of at least this many seconds
 * @param roamingCallSec   FraudRule: roaming non-data records of at least this many seconds
 * @param roamingDataBytes FraudRule: roaming GPR sessions of at least this many bytes
 * @param topicPartitions  partitions of usage.fraud.candidates / usage.fraud when this service creates them
 * @param topicReplicas    replication factor of those topics
 */
@Validated
@ConfigurationProperties(prefix = "fraud")
public record FraudProperties(
        @DefaultValue("600") @Min(1) long longCallSec,
        @DefaultValue("3600") @Min(1) long roamingCallSec,
        @DefaultValue("524288000") @Min(1) long roamingDataBytes,
        @DefaultValue("3") @Min(1) int topicPartitions,
        @DefaultValue("1") @Min(1) short topicReplicas) {
}
