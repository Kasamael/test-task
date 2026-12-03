package com.payments.gateway.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.payments.common.events.BankPaymentReceivedEvent;
import com.payments.common.events.PaymentRequestedEvent;
import com.payments.common.kafka.EventHeaders;
import com.payments.common.kafka.Topics;
import com.payments.common.testsupport.KafkaTestClient;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;

@ExtendWith(OutputCaptureExtension.class)
class GatewayIngestIT extends GatewayIntegrationTest {

    private static KafkaTestClient kafka;

    @Autowired
    TestRestTemplate rest;
    @Autowired
    JdbcClient jdbc;
    @Autowired
    ObjectMapper objectMapper;

    @BeforeAll
    static void connectKafka() {
        kafka = new KafkaTestClient(KAFKA.getBootstrapServers(), Topics.PAYMENT_REQUESTS, Topics.BANK_NOTIFICATIONS);
    }

    @AfterAll
    static void closeKafka() {
        kafka.close();
    }

    @Test
    void merchantRequestIsStoredQueuedAndPublishedWithKeyAndCorrelationId(CapturedOutput output) throws Exception {
        String orderId = "it-" + UUID.randomUUID();
        String correlationId = UUID.randomUUID().toString();

        ResponseEntity<Map> response = postPayment(orderId, "1500", "demo-key-1", correlationId);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(response.getBody()).containsEntry("status", "ACCEPTED").containsEntry("correlationId", correlationId);
        UUID eventId = UUID.fromString((String) response.getBody().get("eventId"));

        assertThat(count("SELECT count(*) FROM inbound_events WHERE id = :id", eventId)).isEqualTo(1);
        assertThat(jdbc.sql("SELECT msg_key FROM outbox_events WHERE id = :id").param("id", eventId)
                .query(String.class).single()).isEqualTo("merchant-1:" + orderId);

        ConsumerRecord<String, String> record = kafka.await(
                KafkaTestClient.header(EventHeaders.EVENT_ID, eventId.toString()), Duration.ofSeconds(20));
        assertThat(record.topic()).isEqualTo(Topics.PAYMENT_REQUESTS);
        assertThat(record.key()).isEqualTo("merchant-1:" + orderId);
        assertThat(EventHeaders.read(record.headers(), EventHeaders.CORRELATION_ID)).isEqualTo(correlationId);
        PaymentRequestedEvent event = objectMapper.readValue(record.value(), PaymentRequestedEvent.class);
        assertThat(event.amount()).isEqualTo(new BigDecimal("1500.00"));
        assertThat(event.callbackUrl()).isEqualTo("http://merchant-mock:8080/webhooks");

        await().atMost(Duration.ofSeconds(10)).until(() ->
                count("SELECT count(*) FROM outbox_events WHERE id = :id AND published_at IS NOT NULL", eventId) == 1);

        // Monitoring: the counter is exported and every log line of the request carries its correlation id.
        assertThat(rest.getForObject("/actuator/prometheus", String.class))
                .contains("gateway_events_received_total{")
                .contains("result=\"accepted\"");
        assertThat(output.getOut())
                .contains("\"correlationId\":\"" + correlationId + "\"")
                .contains("MERCHANT webhook stored");
    }

    @Test
    void repeatedRequestIsAcknowledgedButStoredOnce() {
        String orderId = "dup-" + UUID.randomUUID();

        ResponseEntity<Map> first = postPayment(orderId, "700", "demo-key-1", null);
        ResponseEntity<Map> second = postPayment(orderId, "700", "demo-key-1", null);

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(second.getBody()).containsEntry("status", "DUPLICATE")
                .containsEntry("eventId", first.getBody().get("eventId"));
        assertThat(jdbc.sql("SELECT count(*) FROM inbound_events WHERE external_id = :key")
                .param("key", "merchant-1:" + orderId).query(Long.class).single()).isEqualTo(1);
        assertThat(jdbc.sql("SELECT count(*) FROM outbox_events WHERE msg_key = :key")
                .param("key", "merchant-1:" + orderId).query(Long.class).single()).isEqualTo(1);
    }

    @Test
    void bankNotificationIsPublishedKeyedByCard() throws Exception {
        String bankTx = "tx-" + UUID.randomUUID();
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Bank-Token", "demo-bank-token");
        Map<String, Object> body = Map.of("bankTransactionId", bankTx, "cardNumber", "2200000000000012",
                "amount", 1000, "currency", "RUB", "occurredAt", Instant.now().toString());

        ResponseEntity<Map> response = rest.postForEntity("/api/v1/bank/notifications", new HttpEntity<>(body, headers), Map.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        ConsumerRecord<String, String> record = kafka.await(
                KafkaTestClient.header(EventHeaders.EVENT_ID, (String) response.getBody().get("eventId")), Duration.ofSeconds(20));
        assertThat(record.topic()).isEqualTo(Topics.BANK_NOTIFICATIONS);
        assertThat(record.key()).isEqualTo("2200000000000012");
        BankPaymentReceivedEvent event = objectMapper.readValue(record.value(), BankPaymentReceivedEvent.class);
        assertThat(event.bankTransactionId()).isEqualTo(bankTx);
        assertThat(event.amount()).isEqualTo(new BigDecimal("1000.00"));
    }

    @Test
    void badCredentialsAndInvalidBodiesAreRejectedAndNothingIsStored() {
        String orderId = "rejected-" + UUID.randomUUID();

        assertThat(postPayment(orderId, "100", "wrong-key", null).getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(postPayment(orderId, "-1", "demo-key-1", null).getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

        HttpHeaders bankHeaders = new HttpHeaders();
        bankHeaders.setContentType(MediaType.APPLICATION_JSON);
        bankHeaders.set("X-Bank-Token", "not-the-token");
        assertThat(rest.postForEntity("/api/v1/bank/notifications", new HttpEntity<>(Map.of(), bankHeaders), Map.class)
                .getStatusCode()).isIn(HttpStatus.UNAUTHORIZED, HttpStatus.BAD_REQUEST);

        assertThat(jdbc.sql("SELECT count(*) FROM inbound_events WHERE external_id = :key")
                .param("key", "merchant-1:" + orderId).query(Long.class).single()).isZero();
    }

    private ResponseEntity<Map> postPayment(String orderId, String amount, String apiKey, String correlationId) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Merchant-Id", "merchant-1");
        headers.set("X-Api-Key", apiKey);
        if (correlationId != null) {
            headers.set("X-Correlation-Id", correlationId);
        }
        Map<String, Object> body = Map.of("orderId", orderId, "amount", new BigDecimal(amount), "currency", "RUB");
        return rest.postForEntity("/api/v1/payments", new HttpEntity<>(body, headers), Map.class);
    }

    private long count(String sql, UUID id) {
        return jdbc.sql(sql).param("id", id).query(Long.class).single();
    }
}
