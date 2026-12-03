package com.payments.common.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** Step 1: a merchant asked for a card to receive {@code amount}. Published by gateway-service. */
public record PaymentRequestedEvent(
        UUID eventId,
        String correlationId,
        String merchantId,
        String orderId,
        BigDecimal amount,
        String currency,
        String callbackUrl,
        Instant requestedAt) {

    public static final String TYPE = "PaymentRequested";
}
