package com.payments.processing.payment;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record Payment(
        UUID id,
        String merchantId,
        String orderId,
        BigDecimal amount,
        String currency,
        String cardNumber,
        PaymentStatus status,
        String callbackUrl,
        String correlationId,
        Instant createdAt) {
}
