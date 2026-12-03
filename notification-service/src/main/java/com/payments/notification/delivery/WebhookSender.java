package com.payments.notification.delivery;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryRegistry;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

/**
 * Sends one webhook. Decoration order: Retry(CircuitBreaker(http call)) — every attempt is visible to the breaker,
 * and an open breaker is not retried (it fails fast; the dispatcher reschedules the delivery).
 * Breakers and retries are per merchant, created on first use from the "merchant" config.
 */
@Component
public class WebhookSender {

    private static final Logger log = LoggerFactory.getLogger(WebhookSender.class);
    private static final String CONFIG = "merchant";

    private final RestClient restClient;
    private final CircuitBreakerRegistry circuitBreakers;
    private final RetryRegistry retries;

    public WebhookSender(RestClient.Builder builder,
                         CircuitBreakerRegistry circuitBreakers,
                         RetryRegistry retries,
                         @Value("${app.webhook.connect-timeout}") Duration connectTimeout,
                         @Value("${app.webhook.read-timeout}") Duration readTimeout) {
        JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(
                HttpClient.newBuilder().connectTimeout(connectTimeout).build());
        requestFactory.setReadTimeout(readTimeout);
        this.restClient = builder.requestFactory(requestFactory).build();
        this.circuitBreakers = circuitBreakers;
        this.retries = retries;
        circuitBreakers.getEventPublisher().onEntryAdded(added -> added.getAddedEntry().getEventPublisher()
                .onStateTransition(event -> log.warn("Circuit breaker {}: {}",
                        event.getCircuitBreakerName(), event.getStateTransition())));
        retries.getEventPublisher().onEntryAdded(added -> added.getAddedEntry().getEventPublisher()
                .onRetry(event -> log.warn("Webhook retry {} attempt={} error={}",
                        event.getName(), event.getNumberOfRetryAttempts(), String.valueOf(event.getLastThrowable()))));
    }

    public SendResult send(Delivery delivery) {
        String name = "webhook-" + delivery.merchantId();
        CircuitBreaker circuitBreaker = circuitBreakers.circuitBreaker(name, CONFIG);
        Retry retry = retries.retry(name, CONFIG);
        Supplier<Integer> call = Retry.decorateSupplier(retry,
                CircuitBreaker.decorateSupplier(circuitBreaker, () -> post(delivery)));
        try {
            return SendResult.delivered(call.get());
        } catch (CallNotPermittedException e) {
            return SendResult.circuitOpen(circuitBreaker.getCircuitBreakerConfig()
                    .getWaitIntervalFunctionInOpenState().apply(1));
        } catch (PermanentWebhookException e) {
            return SendResult.rejected(e.status(), e.getMessage());
        } catch (RetryableWebhookException e) {
            return SendResult.failed(e.status(), e.getMessage());
        } catch (RuntimeException e) {
            return SendResult.failed(null, e.toString());
        }
    }

    private int post(Delivery delivery) {
        return restClient.post()
                .uri(delivery.callbackUrl())
                .contentType(MediaType.APPLICATION_JSON)
                .header("X-Event-Id", delivery.id().toString())
                .header("X-Event-Type", delivery.eventType())
                .header("X-Correlation-Id", delivery.correlationId())
                .body(delivery.payload())
                .exchange((request, response) -> {
                    int status = response.getStatusCode().value();
                    return switch (WebhookResponse.classify(status)) {
                        case SUCCESS -> status;
                        case RETRYABLE -> throw new RetryableWebhookException(status);
                        case PERMANENT -> throw new PermanentWebhookException(status);
                    };
                });
    }

    public record SendResult(Outcome outcome, Integer httpStatus, String error, long circuitWaitMs) {

        static SendResult delivered(int status) {
            return new SendResult(Outcome.DELIVERED, status, null, 0);
        }

        static SendResult failed(Integer status, String error) {
            return new SendResult(Outcome.FAILED, status, error, 0);
        }

        static SendResult rejected(int status, String error) {
            return new SendResult(Outcome.REJECTED, status, error, 0);
        }

        static SendResult circuitOpen(long waitMs) {
            return new SendResult(Outcome.CIRCUIT_OPEN, null, "circuit breaker open", waitMs);
        }
    }

    public enum Outcome { DELIVERED, FAILED, REJECTED, CIRCUIT_OPEN }
}
