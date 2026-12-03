package com.payments.notification.delivery;

import com.payments.common.logging.Correlation;
import com.payments.notification.delivery.WebhookSender.SendResult;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Picks due deliveries from the database and sends them in parallel on virtual threads.
 * Every replica runs it; {@code SKIP LOCKED} plus a lease keep replicas from sending the same webhook at once.
 *
 * <p>Retry has two levels: a few quick attempts inside {@link WebhookSender}, then the delivery is rescheduled
 * with exponential backoff (2s, 4s, 8s ... up to 5 min) until {@code max-attempts}, after which it is FAILED.
 */
@Component
public class WebhookDispatcher {

    private static final Logger log = LoggerFactory.getLogger(WebhookDispatcher.class);

    private final DeliveryRepository deliveries;
    private final WebhookSender sender;
    private final MeterRegistry meterRegistry;
    private final int batchSize;
    private final Duration lease;
    private final int maxAttempts;
    private final BackoffPolicy backoff;
    private final Timer deliveryLag;
    private final AtomicLong backlog = new AtomicLong();

    public WebhookDispatcher(DeliveryRepository deliveries, WebhookSender sender, MeterRegistry meterRegistry,
                             @Value("${app.dispatcher.batch-size}") int batchSize,
                             @Value("${app.dispatcher.lease}") Duration lease,
                             @Value("${app.dispatcher.max-attempts}") int maxAttempts,
                             @Value("${app.dispatcher.base-backoff}") Duration baseBackoff,
                             @Value("${app.dispatcher.max-backoff}") Duration maxBackoff) {
        this.deliveries = deliveries;
        this.sender = sender;
        this.meterRegistry = meterRegistry;
        this.batchSize = batchSize;
        this.lease = lease;
        this.maxAttempts = maxAttempts;
        this.backoff = new BackoffPolicy(baseBackoff, maxBackoff);
        this.deliveryLag = Timer.builder("webhook.delivery.lag")
                .description("From notification queued to merchant answering 2xx")
                .register(meterRegistry);
        Gauge.builder("webhook.deliveries.backlog", backlog, AtomicLong::get)
                .description("Webhooks waiting to be delivered (all replicas)")
                .register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${app.dispatcher.interval-ms}")
    public void dispatch() {
        List<Delivery> batch;
        try {
            batch = deliveries.claimDue(batchSize, lease);
        } catch (RuntimeException e) {
            log.error("Cannot claim deliveries, will retry on the next tick", e);
            return;
        }
        if (batch.isEmpty()) {
            return;
        }
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            batch.forEach(delivery -> executor.submit(() -> deliver(delivery)));
        }
    }

    @Scheduled(fixedDelay = 5000)
    public void measureBacklog() {
        backlog.set(deliveries.backlog());
    }

    void deliver(Delivery delivery) {
        try (Correlation.Scope ignored = Correlation.open(delivery.correlationId(), delivery.id())) {
            SendResult result = sender.send(delivery);
            int attempt = delivery.attempts() + 1;
            switch (result.outcome()) {
                case DELIVERED -> {
                    deliveries.markDelivered(delivery.id(), result.httpStatus());
                    deliveryLag.record(Duration.between(delivery.createdAt(), Instant.now()));
                    log.info("Webhook delivered: type={} payment={} merchant={} attempt={} http={}",
                            delivery.eventType(), delivery.paymentId(), delivery.merchantId(), attempt, result.httpStatus());
                }
                case REJECTED -> {
                    deliveries.markFailed(delivery.id(), result.httpStatus(), result.error());
                    log.error("Webhook rejected by merchant, not retrying: type={} payment={} merchant={} http={}",
                            delivery.eventType(), delivery.paymentId(), delivery.merchantId(), result.httpStatus());
                }
                case CIRCUIT_OPEN -> {
                    deliveries.reschedule(delivery.id(), Duration.ofMillis(result.circuitWaitMs()), false, null, result.error());
                    log.warn("Merchant circuit open, webhook postponed {} ms: type={} payment={} merchant={}",
                            result.circuitWaitMs(), delivery.eventType(), delivery.paymentId(), delivery.merchantId());
                }
                case FAILED -> {
                    if (attempt >= maxAttempts) {
                        deliveries.markFailed(delivery.id(), result.httpStatus(), result.error());
                        log.error("Webhook gave up after {} attempts: type={} payment={} merchant={} error={}",
                                attempt, delivery.eventType(), delivery.paymentId(), delivery.merchantId(), result.error());
                    } else {
                        Duration delay = backoff.delayAfter(attempt);
                        deliveries.reschedule(delivery.id(), delay, true, result.httpStatus(), result.error());
                        log.warn("Webhook failed, retry in {}: type={} payment={} merchant={} attempt={} error={}",
                                delay, delivery.eventType(), delivery.paymentId(), delivery.merchantId(), attempt, result.error());
                    }
                }
            }
            Counter.builder("webhook.deliveries")
                    .description("Webhook delivery attempts by outcome")
                    .tag("outcome", result.outcome().name().toLowerCase())
                    .tag("type", delivery.eventType())
                    .tag("merchant", delivery.merchantId())
                    .register(meterRegistry)
                    .increment();
        } catch (RuntimeException e) {
            // The lease runs out and another tick (or replica) picks the delivery up again.
            log.error("Delivery bookkeeping failed for {}", delivery.id(), e);
        }
    }
}
