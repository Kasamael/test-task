package com.payments.common.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * Declares every topic and its dead-letter topic. KafkaAdmin creates the missing ones on startup,
 * so it does not matter which service starts first. Partitions bound how many consumer replicas do work.
 */
@Configuration
public class KafkaTopicsConfig {

    @Bean
    public KafkaAdmin.NewTopics paymentTopics(@Value("${app.kafka.partitions:6}") int partitions,
                                              @Value("${app.kafka.replicas:1}") short replicas) {
        NewTopic[] topics = Topics.ALL.stream()
                .flatMap(name -> java.util.stream.Stream.of(name, name + Topics.DLT_SUFFIX))
                .map(name -> TopicBuilder.name(name).partitions(partitions).replicas(replicas).build())
                .toArray(NewTopic[]::new);
        return new KafkaAdmin.NewTopics(topics);
    }
}
