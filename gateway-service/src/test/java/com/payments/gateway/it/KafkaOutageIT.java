package com.payments.gateway.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.github.dockerjava.api.DockerClient;
import com.payments.common.kafka.EventHeaders;
import com.payments.common.kafka.Topics;
import com.payments.common.testsupport.KafkaTestClient;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.testcontainers.DockerClientFactory;

/**
 * Kafka goes away (the container is paused, so the broker stops answering but keeps its address):
 * the gateway still accepts the webhook, the event waits in the outbox and reaches Kafka after recovery.
 */
class KafkaOutageIT extends GatewayIntegrationTest {

    @Autowired
    TestRestTemplate rest;
    @Autowired
    JdbcClient jdbc;

    @Test
    void eventWaitsInOutboxWhileKafkaIsDownAndIsPublishedAfterRecovery() {
        DockerClient docker = DockerClientFactory.instance().client();
        String orderId = "outage-" + UUID.randomUUID();
        UUID eventId;

        docker.pauseContainerCmd(KAFKA.getContainerId()).exec();
        try {
            ResponseEntity<Map> response = postPayment(orderId);
            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
            eventId = UUID.fromString((String) response.getBody().get("eventId"));

            await().atMost(Duration.ofSeconds(30)).until(() -> jdbc.sql("""
                            SELECT count(*) FROM outbox_events
                            WHERE id = :id AND published_at IS NULL AND attempts >= 1 AND last_error IS NOT NULL
                            """).param("id", eventId).query(Long.class).single() == 1);
        } finally {
            docker.unpauseContainerCmd(KAFKA.getContainerId()).exec();
        }

        await().atMost(Duration.ofSeconds(90)).until(() -> jdbc.sql(
                        "SELECT count(*) FROM outbox_events WHERE id = :id AND published_at IS NOT NULL")
                .param("id", eventId).query(Long.class).single() == 1);
        try (KafkaTestClient kafka = new KafkaTestClient(KAFKA.getBootstrapServers(), Topics.PAYMENT_REQUESTS)) {
            assertThat(kafka.await(KafkaTestClient.header(EventHeaders.EVENT_ID, eventId.toString()), Duration.ofSeconds(20))
                    .key()).isEqualTo("merchant-1:" + orderId);
        }
    }

    private ResponseEntity<Map> postPayment(String orderId) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Merchant-Id", "merchant-1");
        headers.set("X-Api-Key", "demo-key-1");
        return rest.postForEntity("/api/v1/payments",
                new HttpEntity<>(Map.of("orderId", orderId, "amount", new BigDecimal("321")), headers), Map.class);
    }
}
