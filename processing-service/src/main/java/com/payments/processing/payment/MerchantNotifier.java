package com.payments.processing.payment;

import com.payments.common.events.MerchantNotificationEvent;
import com.payments.common.events.NotificationType;
import com.payments.common.kafka.Topics;
import com.payments.common.outbox.OutboxWriter;
import java.time.Instant;
import java.util.UUID;
import org.springframework.stereotype.Component;

/** Queues a merchant notification in the outbox, in the caller's transaction. Keyed by payment id. */
@Component
public class MerchantNotifier {

    private final OutboxWriter outbox;
    private final PaymentRepository payments;

    public MerchantNotifier(OutboxWriter outbox, PaymentRepository payments) {
        this.outbox = outbox;
        this.payments = payments;
    }

    public void notify(NotificationType type, UUID paymentId, String merchantId, String orderId,
                       java.math.BigDecimal amount, String currency, String cardNumber, String callbackUrl,
                       String correlationId, String reason) {
        int sequence = payments.nextNotificationSequence(paymentId);
        MerchantNotificationEvent event = new MerchantNotificationEvent(UUID.randomUUID(), correlationId, type,
                paymentId, sequence, merchantId, orderId, amount, currency, cardNumber, callbackUrl, reason, Instant.now());
        outbox.write(Topics.MERCHANT_NOTIFICATIONS, paymentId.toString(), MerchantNotificationEvent.TYPE,
                event.eventId(), correlationId, event);
    }

    public void notify(NotificationType type, Payment payment, String reason) {
        notify(type, payment.id(), payment.merchantId(), payment.orderId(), payment.amount(), payment.currency(),
                payment.cardNumber(), payment.callbackUrl(), payment.correlationId(), reason);
    }
}
