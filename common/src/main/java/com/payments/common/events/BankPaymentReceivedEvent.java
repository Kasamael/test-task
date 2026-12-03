package com.payments.common.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Step 3: the bank reported that {@code amount} arrived on {@code cardNumber}. Published by gateway-service. */
public record BankPaymentReceivedEvent(
        UUID eventId,
        String correlationId,
        String bankTransactionId,
        String cardNumber,
        BigDecimal amount,
        String currency,
        Instant occurredAt,
        Instant receivedAt) {

    public static final String TYPE = "BankPaymentReceived";
}
