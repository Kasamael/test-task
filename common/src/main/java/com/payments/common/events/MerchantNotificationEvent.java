package com.payments.common.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Something the merchant must be told about. Published by processing-service, delivered by notification-service.
 * {@code sequence} orders notifications of one payment: 1 = card issued, 2 = paid or expired.
 */
public record MerchantNotificationEvent(
        UUID eventId,
        String correlationId,
        NotificationType type,
        UUID paymentId,
        int sequence,
        String merchantId,
        String orderId,
        BigDecimal amount,
        String currency,
        String cardNumber,
        String callbackUrl,
        String reason,
        Instant occurredAt) {

    public static final String TYPE = "MerchantNotification";
}
