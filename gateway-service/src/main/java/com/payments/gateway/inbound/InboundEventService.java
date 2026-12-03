package com.payments.gateway.inbound;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.payments.common.outbox.OutboxWriter;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Stores an incoming webhook in {@code inbound_events} and queues it for Kafka in {@code outbox_events},
 * in one transaction. A repeat of the same webhook (same source + external id) is recognised and not queued again.
 */
@Service
public class InboundEventService {

    private static final Logger log = LoggerFactory.getLogger(InboundEventService.class);

    private final InboundEventRepository repository;
    private final OutboxWriter outbox;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;

    public InboundEventService(InboundEventRepository repository, OutboxWriter outbox, ObjectMapper objectMapper, MeterRegistry meterRegistry) {
        this.repository = repository;
        this.outbox = outbox;
        this.objectMapper = objectMapper;
        this.meterRegistry = meterRegistry;
    }

    @Transactional
    public AcceptResult accept(InboundEvent event) {
        boolean inserted = repository.insertIfAbsent(event.eventId(), event.source().name(), event.eventType(),
                event.externalId(), event.correlationId(), toJson(event.payload()));

        if (!inserted) {
            UUID existing = repository.findId(event.source().name(), event.externalId());
            count(event, "duplicate");
            log.info("Duplicate {} webhook ignored: externalId={} originalEventId={}",
                    event.source(), event.externalId(), existing);
            return new AcceptResult(existing, true);
        }

        outbox.write(event.topic(), event.kafkaKey(), event.eventType(), event.eventId(), event.correlationId(),
                event.payload());
        count(event, "accepted");
        log.info("{} webhook stored: type={} externalId={}", event.source(), event.eventType(), event.externalId());
        return new AcceptResult(event.eventId(), false);
    }

    private void count(InboundEvent event, String result) {
        Counter.builder("gateway.events.received")
                .description("Webhooks received by the gateway")
                .tag("source", event.source().name())
                .tag("type", event.eventType())
                .tag("result", result)
                .register(meterRegistry)
                .increment();
    }

    private String toJson(Object payload) {
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    public enum Source { MERCHANT, BANK }

    public record InboundEvent(UUID eventId, Source source, String eventType, String externalId, String correlationId,
                               String topic, String kafkaKey, Object payload) {
    }

    public record AcceptResult(UUID eventId, boolean duplicate) {
    }
}
