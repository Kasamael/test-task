package com.payments.notification.delivery;

import com.payments.common.events.MerchantNotificationEvent;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/** The body the merchant receives. {@code cardNumber} is set for CARD_ISSUED: the merchant shows it to the payer. */
public record MerchantWebhook(
        UUID eventId,
        String type,
        UUID paymentId,
        String merchantId,
        String orderId,
        String status,
        BigDecimal amount,
        String currency,
        String cardNumber,
        String reason,
        Instant occurredAt) {

    public static MerchantWebhook from(MerchantNotificationEvent event) {
        String status = switch (event.type()) {
            case CARD_ISSUED -> "PENDING";
            case CARD_UNAVAILABLE -> "REJECTED";
            case PAYMENT_SUCCEEDED -> "PAID";
            case PAYMENT_EXPIRED -> "EXPIRED";
        };
        return new MerchantWebhook(event.eventId(), event.type().name(), event.paymentId(), event.merchantId(),
                event.orderId(), status, event.amount(), event.currency(), event.cardNumber(), event.reason(),
                event.occurredAt());
    }
}
