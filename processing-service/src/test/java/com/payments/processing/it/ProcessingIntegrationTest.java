package com.payments.processing.it;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.payments.common.events.BankPaymentReceivedEvent;
import com.payments.common.events.MerchantNotificationEvent;
import com.payments.common.events.NotificationType;
import com.payments.common.events.PaymentRequestedEvent;
import com.payments.common.kafka.Topics;
import com.payments.common.testsupport.Containers;
import com.payments.common.testsupport.KafkaTestClient;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

/** Real Postgres + Kafka; the test plays gateway (publishes requests) and notification-service (reads the results). */
// Boot switches metrics export off in tests by default; we assert on /actuator/prometheus.
@AutoConfigureObservability
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "app.outbox.interval-ms=100",
        "app.kafka.consumer.max-retries=2",
        "app.kafka.consumer.initial-backoff-ms=100",
        "app.kafka.consumer.max-backoff-ms=200"
})
abstract class ProcessingIntegrationTest {

    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = Containers.POSTGRES;

    @ServiceConnection
    static final KafkaContainer KAFKA = Containers.KAFKA;

    static KafkaTestClient kafka;

    @Autowired
    ObjectMapper objectMapper;
    @Autowired
    JdbcClient jdbc;

    @BeforeAll
    static void connectKafka() {
        kafka = new KafkaTestClient(KAFKA.getBootstrapServers(),
                Topics.MERCHANT_NOTIFICATIONS, Topics.PAYMENT_REQUESTS + Topics.DLT_SUFFIX);
    }

    @AfterAll
    static void closeKafka() {
        kafka.close();
    }

    /** Whole roubles, random so tests never compete for the same (card, amount) slot. */
    static BigDecimal uniqueAmount() {
        return BigDecimal.valueOf(ThreadLocalRandom.current().nextInt(100_000, 99_999_999));
    }

    static PaymentRequestedEvent request(BigDecimal amount) {
        return new PaymentRequestedEvent(UUID.randomUUID(), "corr-" + UUID.randomUUID(), "merchant-it",
                "order-" + UUID.randomUUID(), amount, "RUB", "http://merchant/hook", Instant.now());
    }

    static BankPaymentReceivedEvent bank(String cardNumber, BigDecimal amount) {
        return new BankPaymentReceivedEvent(UUID.randomUUID(), "corr-" + UUID.randomUUID(), "tx-" + UUID.randomUUID(),
                cardNumber, amount, "RUB", Instant.now(), Instant.now());
    }

    void publish(PaymentRequestedEvent event) {
        kafka.send(Topics.PAYMENT_REQUESTS, event.merchantId() + ":" + event.orderId(), json(event), event.eventId(),
                PaymentRequestedEvent.TYPE, event.correlationId());
    }

    void publish(BankPaymentReceivedEvent event) {
        kafka.send(Topics.BANK_NOTIFICATIONS, event.cardNumber(), json(event), event.eventId(),
                BankPaymentReceivedEvent.TYPE, event.correlationId());
    }

    MerchantNotificationEvent awaitNotification(UUID paymentId, NotificationType type) {
        var record = kafka.await(r -> r.topic().equals(Topics.MERCHANT_NOTIFICATIONS)
                && r.key().equals(paymentId.toString())
                && parse(r.value()).type() == type, Duration.ofSeconds(30));
        return parse(record.value());
    }

    String json(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    MerchantNotificationEvent parse(String value) {
        try {
            return objectMapper.readValue(value, MerchantNotificationEvent.class);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    String status(UUID paymentId) {
        return jdbc.sql("SELECT status FROM payments WHERE id = :id").param("id", paymentId)
                .query(String.class).optional().orElse(null);
    }
}
