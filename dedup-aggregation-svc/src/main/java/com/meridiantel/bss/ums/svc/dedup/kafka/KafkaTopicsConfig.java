package com.meridiantel.bss.ums.svc.dedup.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.svc.dedup.DedupProperties;

/**
 * Creates the dedup topics on startup if they do not exist (existing ones are left alone). All
 * four need the same partition count: a file's messages share the key and so the partition.
 */
@Configuration
public class KafkaTopicsConfig {

    @Bean
    public KafkaAdmin.NewTopics dedupTopics(DedupProperties p) {
        return new KafkaAdmin.NewTopics(topic(UmsTopics.USAGE_NORMALIZED, p), topic(UmsTopics.USAGE_DEDUPED, p),
                topic(UmsTopics.USAGE_DEDUP_MARKS, p), topic(UmsTopics.USAGE_DEDUP_FILES, p));
    }

    private static NewTopic topic(String name, DedupProperties p) {
        return TopicBuilder.name(name).partitions(p.topicPartitions()).replicas(p.topicReplicas()).build();
    }
}
