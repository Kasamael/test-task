package com.payments.notification.delivery;

import java.time.Instant;
import java.util.UUID;

public record Delivery(
        UUID id,
        UUID paymentId,
        String merchantId,
        String eventType,
        int sequence,
        String callbackUrl,
        String payload,
        String correlationId,
        int attempts,
        Instant createdAt) {
}
