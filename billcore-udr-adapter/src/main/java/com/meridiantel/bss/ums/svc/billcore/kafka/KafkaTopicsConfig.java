package com.meridiantel.bss.ums.svc.billcore.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.svc.billcore.BillcoreProperties;

/** Creates the BillCore adapter topics on startup if they do not exist (existing ones are left alone). */
@Configuration
public class KafkaTopicsConfig {

    @Bean
    public KafkaAdmin.NewTopics billcoreTopics(BillcoreProperties p) {
        return new KafkaAdmin.NewTopics(
                topic(UmsTopics.USAGE_BILLING, p),
                topic(UmsTopics.USAGE_BILLING_FILES, p),
                topic(UmsTopics.USAGE_BILLCORE_FILES, p));
    }

    private static NewTopic topic(String name, BillcoreProperties p) {
        return TopicBuilder.name(name).partitions(p.topicPartitions()).replicas(p.topicReplicas()).build();
    }
}
