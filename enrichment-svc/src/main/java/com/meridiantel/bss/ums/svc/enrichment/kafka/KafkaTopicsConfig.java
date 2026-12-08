package com.meridiantel.bss.ums.svc.enrichment.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.svc.enrichment.EnrichmentProperties;

/**
 * Creates the enrichment topics on startup if they do not exist (existing ones are left alone).
 * usage.rejected is shared with decoder-svc; whichever service starts first creates it.
 */
@Configuration
public class KafkaTopicsConfig {

    @Bean
    public KafkaAdmin.NewTopics enrichmentTopics(EnrichmentProperties p) {
        return new KafkaAdmin.NewTopics(topic(UmsTopics.USAGE_ENRICH, p), topic(UmsTopics.USAGE_ENRICHED, p),
                topic(UmsTopics.USAGE_ENRICHED_BATCHES, p), topic(UmsTopics.USAGE_REJECTED, p));
    }

    private static NewTopic topic(String name, EnrichmentProperties p) {
        return TopicBuilder.name(name).partitions(p.topicPartitions()).replicas(p.topicReplicas()).build();
    }
}
