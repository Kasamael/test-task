package com.payments.notification.delivery;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.payments.notification.delivery.WebhookSender.Outcome;
import com.payments.notification.delivery.WebhookSender.SendResult;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.retry.RetryConfig;
import io.github.resilience4j.retry.RetryRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.web.client.RestClient;

/** Real HTTP against an in-process WireMock; the resilience settings mirror application.yml. */
class WebhookSenderTest {

    private static final WireMockServer merchant = new WireMockServer(options().dynamicPort());

    private CircuitBreakerRegistry circuitBreakers;
    private WebhookSender sender;

    @BeforeAll
    static void startMerchant() {
        merchant.start();
    }

    @AfterAll
    static void stopMerchant() {
        merchant.stop();
    }

    @BeforeEach
    void setUp() {
        merchant.resetAll();
        circuitBreakers = CircuitBreakerRegistry.of(Map.of("merchant", CircuitBreakerConfig.custom()
                .slidingWindowSize(10)
                .minimumNumberOfCalls(5)
                .failureRateThreshold(50)
                .waitDurationInOpenState(Duration.ofSeconds(15))
                .ignoreExceptions(PermanentWebhookException.class)
                .build()));
        RetryRegistry retries = RetryRegistry.of(Map.of("merchant", RetryConfig.custom()
                .maxAttempts(3)
                .waitDuration(Duration.ofMillis(20))
                .ignoreExceptions(CallNotPermittedException.class, PermanentWebhookException.class)
                .build()));
        sender = new WebhookSender(RestClient.builder(), circuitBreakers, retries,
                Duration.ofSeconds(1), Duration.ofMillis(300));
    }

    @Test
    void twoHundredIsDeliveredWithEventHeaders() {
        merchant.stubFor(post("/ok").willReturn(aResponse().withStatus(200)));

        SendResult result = sender.send(delivery("m-1", "/ok"));

        assertThat(result.outcome()).isEqualTo(Outcome.DELIVERED);
        merchant.verify(1, postRequestedFor(urlEqualTo("/ok"))
                .withHeader("X-Correlation-Id", equalTo("corr-1"))
                .withHeader("X-Event-Type", equalTo("CARD_ISSUED")));
    }

    @Test
    void serverErrorIsRetriedThenReportedAsFailed() {
        merchant.stubFor(post("/down").willReturn(aResponse().withStatus(503)));

        SendResult result = sender.send(delivery("m-1", "/down"));

        assertThat(result.outcome()).isEqualTo(Outcome.FAILED);
        assertThat(result.httpStatus()).isEqualTo(503);
        merchant.verify(3, postRequestedFor(urlEqualTo("/down")));
    }

    @Test
    void timeoutIsRetried() {
        merchant.stubFor(post("/slow").willReturn(aResponse().withStatus(200).withFixedDelay(1_000)));

        SendResult result = sender.send(delivery("m-1", "/slow"));

        assertThat(result.outcome()).isEqualTo(Outcome.FAILED);
        merchant.verify(3, postRequestedFor(urlEqualTo("/slow")));
    }

    @Test
    void clientErrorIsNotRetriedAndDoesNotTripTheBreaker() {
        merchant.stubFor(post("/bad").willReturn(aResponse().withStatus(400)));

        for (int i = 0; i < 6; i++) {
            assertThat(sender.send(delivery("m-1", "/bad")).outcome()).isEqualTo(Outcome.REJECTED);
        }

        merchant.verify(6, postRequestedFor(urlEqualTo("/bad")));
        assertThat(circuitBreakers.circuitBreaker("webhook-m-1").getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void eachMerchantHasItsOwnBreaker() {
        merchant.stubFor(post("/a").willReturn(aResponse().withStatus(500)));
        merchant.stubFor(post("/b").willReturn(aResponse().withStatus(200)));

        sender.send(delivery("merchant-a", "/a"));
        sender.send(delivery("merchant-a", "/a"));
        assertThat(circuitBreakers.circuitBreaker("webhook-merchant-a").getState()).isEqualTo(CircuitBreaker.State.OPEN);
        int callsBeforeOpen = merchant.findAll(postRequestedFor(urlEqualTo("/a"))).size();

        SendResult blocked = sender.send(delivery("merchant-a", "/a"));
        SendResult other = sender.send(delivery("merchant-b", "/b"));

        assertThat(blocked.outcome()).isEqualTo(Outcome.CIRCUIT_OPEN);
        assertThat(blocked.circuitWaitMs()).isEqualTo(15_000);
        assertThat(merchant.findAll(postRequestedFor(urlEqualTo("/a")))).hasSize(callsBeforeOpen);
        assertThat(other.outcome()).isEqualTo(Outcome.DELIVERED);
        assertThat(circuitBreakers.circuitBreaker("webhook-merchant-b").getState()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    private static Delivery delivery(String merchantId, String path) {
        return new Delivery(UUID.randomUUID(), UUID.randomUUID(), merchantId, "CARD_ISSUED", 1,
                merchant.baseUrl() + path, "{\"type\":\"CARD_ISSUED\"}", "corr-1", 0, Instant.now());
    }
}
