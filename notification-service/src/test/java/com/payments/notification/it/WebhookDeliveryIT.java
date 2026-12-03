package com.payments.notification.it;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.payments.common.events.MerchantNotificationEvent;
import com.payments.common.events.NotificationType;
import com.payments.common.kafka.Topics;
import com.payments.common.testsupport.Containers;
import com.payments.common.testsupport.KafkaTestClient;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Real Postgres + Kafka, WireMock as the merchant. Every test uses its own merchant id and URL path,
 * so retries left over from one test never show up in another one's request counts.
 */
// Boot switches metrics export off in tests by default; we assert on /actuator/prometheus.
@AutoConfigureObservability
@SpringBootTest(properties = {
        "app.dispatcher.interval-ms=100",
        "app.dispatcher.base-backoff=PT0.2S",
        "app.dispatcher.max-backoff=PT1S",
        "app.dispatcher.max-attempts=5"
})
class WebhookDeliveryIT {

    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = Containers.POSTGRES;

    @ServiceConnection
    static final KafkaContainer KAFKA = Containers.KAFKA;

    static final WireMockServer merchant = new WireMockServer(options().dynamicPort());
    static KafkaTestClient kafka;

    @Autowired
    ObjectMapper objectMapper;
    @Autowired
    JdbcClient jdbc;
    @Autowired
    CircuitBreakerRegistry circuitBreakers;
    @Autowired
    MeterRegistry meterRegistry;

    @BeforeAll
    static void start() {
        merchant.start();
        kafka = new KafkaTestClient(KAFKA.getBootstrapServers());
    }

    @AfterAll
    static void stop() {
        kafka.close();
        merchant.stop();
    }

    @Test
    void merchantAnswering200GetsTheWebhookOnceAndItIsMarkedDelivered() {
        String path = "/ok-" + UUID.randomUUID();
        merchant.stubFor(post(path).willReturn(aResponse().withStatus(200)));
        MerchantNotificationEvent event = event("m-ok-" + UUID.randomUUID(), path);

        publish(event);

        awaitStatus(event, "DELIVERED");
        merchant.verify(1, postRequestedFor(urlEqualTo(path))
                .withHeader("X-Event-Id", equalTo(event.eventId().toString()))
                .withHeader("X-Correlation-Id", equalTo(event.correlationId()))
                .withRequestBody(matchingJsonPath("$.type", equalTo("CARD_ISSUED")))
                .withRequestBody(matchingJsonPath("$.status", equalTo("PENDING")))
                .withRequestBody(matchingJsonPath("$.cardNumber", equalTo("2200000000000012"))));
    }

    @Test
    void merchantFailingTwiceThenRecoveringGetsTheWebhookOnTheThirdTry() {
        String path = "/flaky-" + UUID.randomUUID();
        String scenario = "flaky-" + path;
        merchant.stubFor(post(path).inScenario(scenario).whenScenarioStateIs(STARTED)
                .willReturn(aResponse().withStatus(503)).willSetStateTo("second"));
        merchant.stubFor(post(path).inScenario(scenario).whenScenarioStateIs("second")
                .willReturn(aResponse().withStatus(503)).willSetStateTo("third"));
        merchant.stubFor(post(path).inScenario(scenario).whenScenarioStateIs("third")
                .willReturn(aResponse().withStatus(200)));
        MerchantNotificationEvent event = event("m-flaky-" + UUID.randomUUID(), path);

        publish(event);

        awaitStatus(event, "DELIVERED");
        merchant.verify(3, postRequestedFor(urlEqualTo(path)));
    }

    @Test
    void merchantThatKeepsFailingOpensItsBreakerAndStopsReceivingCalls() {
        String merchantId = "m-down-" + UUID.randomUUID();
        String path = "/down-" + UUID.randomUUID();
        merchant.stubFor(post(path).willReturn(aResponse().withStatus(500)));

        for (int i = 0; i < 3; i++) {
            publish(event(merchantId, path));
        }

        await().atMost(Duration.ofSeconds(30)).until(() -> circuitBreakers.find("webhook-" + merchantId)
                .map(cb -> cb.getState() == CircuitBreaker.State.OPEN).orElse(false));
        int callsWhenOpened = calls(path);
        // The breaker waits 15 s before probing again: no call may reach the merchant meanwhile.
        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(5)).until(() -> calls(path) == callsWhenOpened);
    }

    @Test
    void oneMerchantBeingDownDoesNotStopWebhooksToAnother() {
        String downPath = "/a-" + UUID.randomUUID();
        String upPath = "/b-" + UUID.randomUUID();
        merchant.stubFor(post(downPath).willReturn(aResponse().withStatus(500)));
        merchant.stubFor(post(upPath).willReturn(aResponse().withStatus(200)));
        String merchantA = "m-a-" + UUID.randomUUID();
        for (int i = 0; i < 3; i++) {
            publish(event(merchantA, downPath));
        }
        MerchantNotificationEvent toB = event("m-b-" + UUID.randomUUID(), upPath);

        publish(toB);

        awaitStatus(toB, "DELIVERED");
        assertThat(jdbc.sql("SELECT count(*) FROM webhook_deliveries WHERE merchant_id = :m AND status = 'DELIVERED'")
                .param("m", merchantA).query(Long.class).single()).isZero();
    }

    @Test
    void sameEventFromKafkaTwiceCallsTheMerchantOnce() {
        String path = "/dup-" + UUID.randomUUID();
        merchant.stubFor(post(path).willReturn(aResponse().withStatus(200)));
        MerchantNotificationEvent event = event("m-dup-" + UUID.randomUUID(), path);
        double duplicatesBefore = duplicates();

        publish(event);
        publish(event);

        awaitStatus(event, "DELIVERED");
        await().atMost(Duration.ofSeconds(20)).until(() -> duplicates() > duplicatesBefore);
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(4)).until(() -> calls(path) == 1);
    }

    private MerchantNotificationEvent event(String merchantId, String path) {
        return new MerchantNotificationEvent(UUID.randomUUID(), "corr-" + UUID.randomUUID(), NotificationType.CARD_ISSUED,
                UUID.randomUUID(), 1, merchantId, "order-" + UUID.randomUUID(), new BigDecimal("1500.00"), "RUB",
                "2200000000000012", merchant.baseUrl() + path, null, Instant.now());
    }

    private void publish(MerchantNotificationEvent event) {
        try {
            kafka.send(Topics.MERCHANT_NOTIFICATIONS, event.paymentId().toString(), objectMapper.writeValueAsString(event),
                    event.eventId(), MerchantNotificationEvent.TYPE, event.correlationId());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private void awaitStatus(MerchantNotificationEvent event, String status) {
        await().atMost(Duration.ofSeconds(30)).until(() -> status.equals(jdbc.sql(
                        "SELECT status FROM webhook_deliveries WHERE id = :id")
                .param("id", event.eventId()).query(String.class).optional().orElse(null)));
    }

    private int calls(String path) {
        return merchant.findAll(postRequestedFor(urlEqualTo(path))).size();
    }

    private double duplicates() {
        Counter counter = meterRegistry.find("webhook.enqueued").tag("result", "duplicate").counter();
        return counter == null ? 0 : counter.count();
    }
}
