package com.payments.common.outbox;

import java.util.List;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
@ConditionalOnProperty(prefix = "app.outbox", name = "enabled", havingValue = "true")
public class OutboxRepository {

    private final JdbcClient jdbc;

    public OutboxRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Oldest unsent rows, locked for this transaction; rows locked by another relay are skipped. */
    public List<OutboxRow> lockUnpublished(int limit) {
        return jdbc.sql("""
                        SELECT id, topic, msg_key, event_type, correlation_id, CAST(payload AS text) AS payload
                        FROM outbox_events
                        WHERE published_at IS NULL
                        ORDER BY created_at
                        LIMIT :limit
                        FOR UPDATE SKIP LOCKED
                        """)
                .param("limit", limit)
                .query((rs, i) -> new OutboxRow(
                        rs.getObject("id", UUID.class),
                        rs.getString("topic"),
                        rs.getString("msg_key"),
                        rs.getString("event_type"),
                        rs.getString("correlation_id"),
                        rs.getString("payload")))
                .list();
    }

    public void markPublished(UUID id) {
        jdbc.sql("UPDATE outbox_events SET published_at = now(), attempts = attempts + 1 WHERE id = :id")
                .param("id", id)
                .update();
    }

    public void markFailed(UUID id, String error) {
        jdbc.sql("UPDATE outbox_events SET attempts = attempts + 1, last_error = :error WHERE id = :id")
                .param("id", id)
                .param("error", error)
                .update();
    }

    public long countUnpublished() {
        return jdbc.sql("SELECT count(*) FROM outbox_events WHERE published_at IS NULL").query(Long.class).single();
    }

    public record OutboxRow(UUID id, String topic, String key, String eventType, String correlationId, String payload) {
    }
}
