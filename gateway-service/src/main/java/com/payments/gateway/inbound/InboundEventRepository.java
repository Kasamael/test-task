package com.payments.gateway.inbound;

import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class InboundEventRepository {

    private final JdbcClient jdbc;

    public InboundEventRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** @return {@code false} if a webhook with the same source + external id is already stored. */
    public boolean insertIfAbsent(UUID id, String source, String eventType, String externalId, String correlationId,
                                  String payloadJson) {
        return jdbc.sql("""
                        INSERT INTO inbound_events (id, source, event_type, external_id, correlation_id, payload)
                        VALUES (:id, :source, :type, :externalId, :correlationId, CAST(:payload AS jsonb))
                        ON CONFLICT (source, external_id) DO NOTHING
                        """)
                .param("id", id)
                .param("source", source)
                .param("type", eventType)
                .param("externalId", externalId)
                .param("correlationId", correlationId)
                .param("payload", payloadJson)
                .update() == 1;
    }

    public UUID findId(String source, String externalId) {
        return jdbc.sql("SELECT id FROM inbound_events WHERE source = :source AND external_id = :externalId")
                .param("source", source)
                .param("externalId", externalId)
                .query(UUID.class)
                .single();
    }
}
