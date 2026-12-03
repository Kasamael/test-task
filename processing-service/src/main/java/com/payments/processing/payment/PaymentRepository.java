package com.payments.processing.payment;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class PaymentRepository {

    private static final String COLUMNS = """
            id, merchant_id, order_id, amount, currency, card_number, status, callback_url, correlation_id, created_at
            """;

    private final JdbcClient jdbc;

    public PaymentRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void insertPending(UUID id, String merchantId, String orderId, BigDecimal amount, String currency,
                              Card card, String callbackUrl, String correlationId, Duration ttl) {
        jdbc.sql("""
                        INSERT INTO payments (id, merchant_id, order_id, amount, currency, card_id, card_number, status,
                                              callback_url, correlation_id, expires_at)
                        VALUES (:id, :merchantId, :orderId, :amount, :currency, :cardId, :cardNumber, 'PENDING',
                                :callbackUrl, :correlationId, now() + make_interval(secs => :ttlSeconds))
                        """)
                .param("id", id)
                .param("merchantId", merchantId)
                .param("orderId", orderId)
                .param("amount", amount)
                .param("currency", currency)
                .param("cardId", card.id())
                .param("cardNumber", card.cardNumber())
                .param("callbackUrl", callbackUrl)
                .param("correlationId", correlationId)
                .param("ttlSeconds", (double) ttl.toSeconds())
                .update();
    }

    public void insertRejected(UUID id, String merchantId, String orderId, BigDecimal amount, String currency,
                               String callbackUrl, String correlationId) {
        jdbc.sql("""
                        INSERT INTO payments (id, merchant_id, order_id, amount, currency, status, callback_url, correlation_id)
                        VALUES (:id, :merchantId, :orderId, :amount, :currency, 'REJECTED', :callbackUrl, :correlationId)
                        """)
                .param("id", id)
                .param("merchantId", merchantId)
                .param("orderId", orderId)
                .param("amount", amount)
                .param("currency", currency)
                .param("callbackUrl", callbackUrl)
                .param("correlationId", correlationId)
                .update();
    }

    /** Step 3 of the TZ: the pending payment on this card with exactly this amount, locked for update. */
    public Optional<Payment> lockPendingMatch(String cardNumber, BigDecimal amount, String currency) {
        return jdbc.sql("SELECT " + COLUMNS + """
                        FROM payments
                        WHERE card_number = :cardNumber AND amount = :amount AND currency = :currency AND status = 'PENDING'
                        FOR UPDATE
                        """)
                .param("cardNumber", cardNumber)
                .param("amount", amount)
                .param("currency", currency)
                .query(PaymentRepository::map)
                .optional();
    }

    public List<Payment> lockExpired(int limit) {
        return jdbc.sql("SELECT " + COLUMNS + """
                        FROM payments
                        WHERE status = 'PENDING' AND expires_at < now()
                        ORDER BY expires_at
                        LIMIT :limit
                        FOR UPDATE SKIP LOCKED
                        """)
                .param("limit", limit)
                .query(PaymentRepository::map)
                .list();
    }

    /** Guarded by status: returns {@code false} if the payment is no longer PENDING. */
    public boolean markPaid(UUID id, String bankTransactionId) {
        return jdbc.sql("""
                        UPDATE payments SET status = 'PAID', bank_transaction_id = :bankTx, paid_at = now(), updated_at = now()
                        WHERE id = :id AND status = 'PENDING'
                        """)
                .param("id", id)
                .param("bankTx", bankTransactionId)
                .update() == 1;
    }

    /** Guarded by status: returns {@code false} if the payment is no longer PENDING. */
    public boolean markExpired(UUID id) {
        return jdbc.sql("UPDATE payments SET status = 'EXPIRED', updated_at = now() WHERE id = :id AND status = 'PENDING'")
                .param("id", id)
                .update() == 1;
    }

    /** Sequence number of the next merchant notification for this payment (1, 2, ...). */
    public int nextNotificationSequence(UUID id) {
        return jdbc.sql("UPDATE payments SET notification_seq = notification_seq + 1 WHERE id = :id RETURNING notification_seq")
                .param("id", id)
                .query(Integer.class)
                .single();
    }

    public void insertUnmatched(UUID id, String bankTransactionId, String cardNumber, BigDecimal amount, String currency,
                                OffsetDateTime occurredAt, String correlationId) {
        jdbc.sql("""
                        INSERT INTO unmatched_bank_payments (id, bank_transaction_id, card_number, amount, currency,
                                                             occurred_at, correlation_id)
                        VALUES (:id, :bankTx, :cardNumber, :amount, :currency, :occurredAt, :correlationId)
                        ON CONFLICT (bank_transaction_id) DO NOTHING
                        """)
                .param("id", id)
                .param("bankTx", bankTransactionId)
                .param("cardNumber", cardNumber)
                .param("amount", amount)
                .param("currency", currency)
                .param("occurredAt", occurredAt)
                .param("correlationId", correlationId)
                .update();
    }

    private static Payment map(ResultSet rs, int row) throws SQLException {
        return new Payment(
                rs.getObject("id", UUID.class),
                rs.getString("merchant_id"),
                rs.getString("order_id"),
                rs.getBigDecimal("amount"),
                rs.getString("currency"),
                rs.getString("card_number"),
                PaymentStatus.valueOf(rs.getString("status")),
                rs.getString("callback_url"),
                rs.getString("correlation_id"),
                rs.getObject("created_at", OffsetDateTime.class).toInstant());
    }
}
