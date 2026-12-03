package com.payments.processing.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.payments.processing.ProcessingApplication;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

/** Horizontal scaling: a second instance joins the same consumer group and takes over part of the partitions. */
class ReplicasShareWorkIT extends ProcessingIntegrationTest {

    private static final String LISTENER = "payment-requests";

    @Autowired
    KafkaListenerEndpointRegistry thisReplica;

    @Test
    void twoReplicasInOneGroupSplitThePartitionsWithoutOverlap() {
        // Command-line args, not builder properties: those rank below application.yml and would be ignored.
        try (ConfigurableApplicationContext secondReplica = new SpringApplicationBuilder(ProcessingApplication.class)
                .run("--server.port=0",
                        "--spring.datasource.url=" + POSTGRES.getJdbcUrl(),
                        "--spring.datasource.username=" + POSTGRES.getUsername(),
                        "--spring.datasource.password=" + POSTGRES.getPassword(),
                        "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers())) {
            KafkaListenerEndpointRegistry other = secondReplica.getBean(KafkaListenerEndpointRegistry.class);

            await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
                Set<TopicPartition> mine = assigned(thisReplica);
                Set<TopicPartition> theirs = assigned(other);
                assertThat(mine).isNotEmpty();
                assertThat(theirs).isNotEmpty();
                assertThat(mine).doesNotContainAnyElementsOf(theirs);
                Set<TopicPartition> all = new HashSet<>(mine);
                all.addAll(theirs);
                assertThat(all).hasSize(6);
            });
        }
    }

    private static Set<TopicPartition> assigned(KafkaListenerEndpointRegistry registry) {
        MessageListenerContainer container = registry.getListenerContainer(LISTENER);
        return container == null || container.getAssignedPartitions() == null
                ? Set.of()
                : new HashSet<>(container.getAssignedPartitions());
    }
}
