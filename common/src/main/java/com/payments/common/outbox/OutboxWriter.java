package com.payments.common.outbox;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Writes an event to {@code outbox_events} inside the caller's transaction. The business change and
 * the event commit together or not at all; {@link OutboxRelay} ships it to Kafka afterwards.
 */
@Component
@ConditionalOnProperty(prefix = "app.outbox", name = "enabled", havingValue = "true")
public class OutboxWriter {

    private final JdbcClient jdbc;
    private final ObjectMapper objectMapper;

    public OutboxWriter(JdbcClient jdbc, ObjectMapper objectMapper) {
        this.jdbc = jdbc;
        this.objectMapper = objectMapper;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void write(String topic, String key, String eventType, UUID eventId, String correlationId, Object payload) {
        jdbc.sql("""
                        INSERT INTO outbox_events (id, topic, msg_key, event_type, correlation_id, payload)
                        VALUES (:id, :topic, :key, :type, :correlationId, CAST(:payload AS jsonb))
                        """)
                .param("id", eventId)
                .param("topic", topic)
                .param("key", key)
                .param("type", eventType)
                .param("correlationId", correlationId)
                .param("payload", toJson(payload))
                .update();
    }

    private String toJson(Object payload) {
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize outbox payload " + payload.getClass().getSimpleName(), e);
        }
    }
}
