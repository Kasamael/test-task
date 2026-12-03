package com.payments.notification.delivery;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class DeliveryRepository {

    private final JdbcClient jdbc;

    public DeliveryRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** @return {@code false} if this event is already queued (Kafka redelivery). */
    public boolean enqueue(UUID id, UUID paymentId, String merchantId, String eventType, int sequence,
                           String callbackUrl, String payload, String correlationId) {
        return jdbc.sql("""
                        INSERT INTO webhook_deliveries (id, payment_id, merchant_id, event_type, sequence, callback_url,
                                                        payload, correlation_id)
                        VALUES (:id, :paymentId, :merchantId, :eventType, :sequence, :callbackUrl,
                                CAST(:payload AS jsonb), :correlationId)
                        ON CONFLICT DO NOTHING
                        """)
                .param("id", id)
                .param("paymentId", paymentId)
                .param("merchantId", merchantId)
                .param("eventType", eventType)
                .param("sequence", sequence)
                .param("callbackUrl", callbackUrl)
                .param("payload", payload)
                .param("correlationId", correlationId)
                .update() == 1;
    }

    /**
     * Claims due deliveries for this replica: due PENDING/RETRY rows, plus IN_PROGRESS rows whose lease ran out
     * (the replica that held them died). A notification waits until the previous one of the same payment is
     * finished, so the merchant never sees "paid" before "card issued".
     */
    public List<Delivery> claimDue(int limit, Duration lease) {
        return jdbc.sql("""
                        WITH due AS (
                            SELECT d.id
                            FROM webhook_deliveries d
                            WHERE ((d.status IN ('PENDING', 'RETRY') AND d.next_attempt_at <= now())
                                   OR (d.status = 'IN_PROGRESS' AND d.locked_until < now()))
                              AND (d.sequence = 1 OR EXISTS (
                                    SELECT 1 FROM webhook_deliveries prev
                                    WHERE prev.payment_id = d.payment_id
                                      AND prev.sequence = d.sequence - 1
                                      AND prev.status IN ('DELIVERED', 'FAILED')))
                            ORDER BY d.next_attempt_at
                            LIMIT :limit
                            FOR UPDATE SKIP LOCKED
                        )
                        UPDATE webhook_deliveries w
                        SET status = 'IN_PROGRESS', locked_until = now() + make_interval(secs => :leaseSeconds)
                        FROM due
                        WHERE w.id = due.id
                        RETURNING w.id, w.payment_id, w.merchant_id, w.event_type, w.sequence, w.callback_url,
                                  CAST(w.payload AS text) AS payload, w.correlation_id, w.attempts, w.created_at
                        """)
                .param("limit", limit)
                .param("leaseSeconds", (double) lease.toSeconds())
                .query(DeliveryRepository::map)
                .list();
    }

    public void markDelivered(UUID id, int httpStatus) {
        jdbc.sql("""
                        UPDATE webhook_deliveries
                        SET status = 'DELIVERED', attempts = attempts + 1, delivered_at = now(), locked_until = NULL,
                            last_http_status = :status, last_error = NULL
                        WHERE id = :id
                        """)
                .param("id", id)
                .param("status", httpStatus)
                .update();
    }

    public void markFailed(UUID id, Integer httpStatus, String error) {
        jdbc.sql("""
                        UPDATE webhook_deliveries
                        SET status = 'FAILED', attempts = attempts + 1, locked_until = NULL,
                            last_http_status = :status, last_error = :error
                        WHERE id = :id
                        """)
                .param("id", id)
                .param("status", httpStatus)
                .param("error", error)
                .update();
    }

    public void reschedule(UUID id, Duration delay, boolean countAttempt, Integer httpStatus, String error) {
        jdbc.sql("""
                        UPDATE webhook_deliveries
                        SET status = 'RETRY', attempts = attempts + :increment, locked_until = NULL,
                            next_attempt_at = now() + make_interval(secs => :delaySeconds),
                            last_http_status = :status, last_error = :error
                        WHERE id = :id
                        """)
                .param("id", id)
                .param("increment", countAttempt ? 1 : 0)
                .param("delaySeconds", delay.toMillis() / 1000.0)
                .param("status", httpStatus)
                .param("error", error)
                .update();
    }

    public long backlog() {
        return jdbc.sql("SELECT count(*) FROM webhook_deliveries WHERE status IN ('PENDING', 'RETRY', 'IN_PROGRESS')")
                .query(Long.class)
                .single();
    }

    private static Delivery map(ResultSet rs, int row) throws SQLException {
        return new Delivery(
                rs.getObject("id", UUID.class),
                rs.getObject("payment_id", UUID.class),
                rs.getString("merchant_id"),
                rs.getString("event_type"),
                rs.getInt("sequence"),
                rs.getString("callback_url"),
                rs.getString("payload"),
                rs.getString("correlation_id"),
                rs.getInt("attempts"),
                rs.getObject("created_at", OffsetDateTime.class).toInstant());
    }
}
