package com.payments.processing.payment;

import java.math.BigDecimal;
import java.util.Optional;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class CardRepository {

    private final JdbcClient jdbc;

    public CardRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Picks an active card that has no pending payment for this amount, least recently used first.
     * {@code SKIP LOCKED} lets parallel replicas pick different cards instead of waiting on each other;
     * the unique index (card_id, amount) WHERE PENDING is the final guard if two still collide.
     * With {@code skipLocked = false} it waits for busy cards instead: used when every free card was locked.
     */
    public Optional<Card> lockFreeCardFor(BigDecimal amount, boolean skipLocked) {
        return jdbc.sql("""
                        SELECT c.id, c.card_number
                        FROM cards c
                        WHERE c.active
                          AND NOT EXISTS (SELECT 1 FROM payments p
                                          WHERE p.card_id = c.id AND p.status = 'PENDING' AND p.amount = :amount)
                        ORDER BY c.last_used_at NULLS FIRST, c.id
                        LIMIT 1
                        FOR UPDATE OF c
                        """ + (skipLocked ? " SKIP LOCKED" : ""))
                .param("amount", amount)
                .query((rs, i) -> new Card(rs.getLong("id"), rs.getString("card_number")))
                .optional();
    }

    public void markUsed(long cardId) {
        jdbc.sql("UPDATE cards SET last_used_at = now() WHERE id = :id").param("id", cardId).update();
    }
}
