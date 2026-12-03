package com.payments.common.outbox;

import com.payments.common.kafka.EventHeaders;
import com.payments.common.logging.Correlation;
import com.payments.common.outbox.OutboxRepository.OutboxRow;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Polls {@code outbox_events} and publishes unsent rows to Kafka.
 *
 * <p>Rows are claimed with {@code FOR UPDATE SKIP LOCKED}, so any number of replicas can run the relay
 * without sending the same row twice at the same time. A failed send stops the batch (keeps order) and is
 * retried on the next tick. The {@code kafka-publisher} circuit breaker stops hammering a broker that is down.
 * Delivery is at-least-once: a row whose send succeeded but whose commit failed is sent again,
 * which every consumer tolerates (idempotent by event id).
 */
@Component
@ConditionalOnProperty(prefix = "app.outbox", name = "enabled", havingValue = "true")
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository outbox;
    private final TransactionTemplate tx;
    private final KafkaTemplate<String, String> kafka;
    private final CircuitBreaker circuitBreaker;
    private final MeterRegistry meterRegistry;
    private final int batchSize;
    private final long sendTimeoutMs;
    private final AtomicLong pending = new AtomicLong();

    public OutboxRelay(OutboxRepository outbox,
                       TransactionTemplate tx,
                       KafkaTemplate<String, String> kafka,
                       CircuitBreakerRegistry circuitBreakers,
                       MeterRegistry meterRegistry,
                       @Value("${app.outbox.batch-size:100}") int batchSize,
                       @Value("${app.outbox.send-timeout-ms:5000}") long sendTimeoutMs) {
        this.outbox = outbox;
        this.tx = tx;
        this.kafka = kafka;
        this.circuitBreaker = circuitBreakers.circuitBreaker("kafka-publisher");
        this.meterRegistry = meterRegistry;
        this.batchSize = batchSize;
        this.sendTimeoutMs = sendTimeoutMs;
        Gauge.builder("outbox.events.pending", pending, AtomicLong::get)
                .description("Outbox rows not yet published to Kafka")
                .register(meterRegistry);
        this.circuitBreaker.getEventPublisher().onStateTransition(event ->
                log.warn("Kafka publisher circuit breaker: {}", event.getStateTransition()));
    }

    /** @return how many rows were published in this tick. */
    @Scheduled(fixedDelayString = "${app.outbox.interval-ms:200}")
    public int relay() {
        Integer sent = tx.execute(status -> publishBatch());
        return sent == null ? 0 : sent;
    }

    @Scheduled(fixedDelayString = "${app.outbox.backlog-check-ms:5000}")
    public void measureBacklog() {
        pending.set(outbox.countUnpublished());
    }

    private int publishBatch() {
        List<OutboxRow> rows = outbox.lockUnpublished(batchSize);
        int sent = 0;
        for (OutboxRow row : rows) {
            try (Correlation.Scope ignored = Correlation.open(row.correlationId(), row.id())) {
                try {
                    circuitBreaker.executeCallable(() -> send(row));
                    outbox.markPublished(row.id());
                    counter("outbox.events.published", row).increment();
                    log.info("Event published to Kafka: topic={} type={} key={}", row.topic(), row.eventType(), row.key());
                    sent++;
                } catch (CallNotPermittedException e) {
                    log.warn("Kafka publisher circuit is open, {} events wait for the next tick", rows.size() - sent);
                    break;
                } catch (Exception e) {
                    outbox.markFailed(row.id(), String.valueOf(e));
                    counter("outbox.events.failed", row).increment();
                    log.error("Event publish failed, will retry: topic={} type={}", row.topic(), row.eventType(), e);
                    break;
                }
            }
        }
        return sent;
    }

    private Object send(OutboxRow row) throws Exception {
        ProducerRecord<String, String> record = new ProducerRecord<>(row.topic(), row.key(), row.payload());
        EventHeaders.write(record.headers(), EventHeaders.EVENT_ID, row.id().toString());
        EventHeaders.write(record.headers(), EventHeaders.EVENT_TYPE, row.eventType());
        EventHeaders.write(record.headers(), EventHeaders.CORRELATION_ID, row.correlationId());
        return kafka.send(record).get(sendTimeoutMs, TimeUnit.MILLISECONDS);
    }

    private Counter counter(String name, OutboxRow row) {
        return Counter.builder(name).tag("topic", row.topic()).tag("type", row.eventType()).register(meterRegistry);
    }
}
