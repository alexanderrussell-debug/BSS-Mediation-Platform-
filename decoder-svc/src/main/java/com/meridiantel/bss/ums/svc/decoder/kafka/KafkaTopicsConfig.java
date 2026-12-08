package com.meridiantel.bss.ums.svc.decoder.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import com.meridiantel.bss.ums.contract.UmsTopics;
import com.meridiantel.bss.ums.svc.decoder.DecoderProperties;

/** Creates the decoder topics on startup if they do not exist (existing ones are left alone). */
@Configuration
public class KafkaTopicsConfig {

    @Bean
    public KafkaAdmin.NewTopics decoderTopics(DecoderProperties p) {
        return new KafkaAdmin.NewTopics(
                topic(UmsTopics.USAGE_RAW, p), topic(UmsTopics.USAGE_REJECTED, p), topic(UmsTopics.USAGE_FILES, p));
    }

    private static NewTopic topic(String name, DecoderProperties p) {
        return TopicBuilder.name(name).partitions(p.topicPartitions()).replicas(p.topicReplicas()).build();
    }
}
