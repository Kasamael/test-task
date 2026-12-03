package com.payments.processing.payment;

import com.payments.common.events.BankPaymentReceivedEvent;
import com.payments.common.events.NotificationType;
import com.payments.common.events.PaymentRequestedEvent;
import com.payments.common.logging.CardMask;
import com.payments.common.money.Money;
import java.math.BigDecimal;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * The business rules of the TZ. Each method is one transaction: inbox mark + payment change + outbox event.
 * If anything fails the whole thing rolls back and the Kafka record is retried.
 */
@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);
    private static final String REQUESTS_CONSUMER = "payment-requests";
    private static final String BANK_CONSUMER = "bank-notifications";

    private final PaymentRepository payments;
    private final CardRepository cards;
    private final InboxRepository inbox;
    private final MerchantNotifier notifier;
    private final MeterRegistry meterRegistry;
    private final Duration ttl;
    private final Timer timeToPay;

    public PaymentService(PaymentRepository payments, CardRepository cards, InboxRepository inbox,
                          MerchantNotifier notifier, MeterRegistry meterRegistry,
                          @Value("${app.payment.ttl}") Duration ttl) {
        this.payments = payments;
        this.cards = cards;
        this.inbox = inbox;
        this.notifier = notifier;
        this.meterRegistry = meterRegistry;
        this.ttl = ttl;
        this.timeToPay = Timer.builder("payments.time.to.pay")
                .description("From card issued to bank confirmation")
                .register(meterRegistry);
    }

    /** Steps 1-2: allocate a card for the requested amount and tell the merchant which one. */
    @Transactional
    public void onPaymentRequested(PaymentRequestedEvent event) {
        if (!inbox.markProcessed(event.eventId(), REQUESTS_CONSUMER)) {
            outcome("payments.requests", "duplicate");
            log.info("Payment request already processed, skipping");
            return;
        }
        // One request -> one payment: the event id doubles as the payment id, so a reprocessed event cannot fork it.
        UUID paymentId = event.eventId();
        BigDecimal amount = Money.normalize(event.amount());
        Optional<Card> card = cards.lockFreeCardFor(amount, true);
        if (card.isEmpty()) {
            // Free cards may exist but be locked by parallel allocations right now: wait for them before giving up.
            card = cards.lockFreeCardFor(amount, false);
        }
        if (card.isEmpty()) {
            payments.insertRejected(paymentId, event.merchantId(), event.orderId(), amount, event.currency(),
                    event.callbackUrl(), event.correlationId());
            notifier.notify(NotificationType.CARD_UNAVAILABLE, paymentId, event.merchantId(), event.orderId(),
                    amount, event.currency(), null, event.callbackUrl(), event.correlationId(),
                    "No free card for this amount");
            outcome("payments.requests", "no_card");
            log.warn("No free card for amount={}, payment {} rejected", amount, paymentId);
            return;
        }
        payments.insertPending(paymentId, event.merchantId(), event.orderId(), amount, event.currency(),
                card.get(), event.callbackUrl(), event.correlationId(), ttl);
        cards.markUsed(card.get().id());
        notifier.notify(NotificationType.CARD_ISSUED, paymentId, event.merchantId(), event.orderId(), amount,
                event.currency(), card.get().cardNumber(), event.callbackUrl(), event.correlationId(), null);
        outcome("payments.requests", "card_issued");
        log.info("Card issued: payment={} merchant={} orderId={} card={} amount={}", paymentId, event.merchantId(),
                event.orderId(), CardMask.mask(card.get().cardNumber()), amount);
    }

    /** Steps 3-4: find the pending payment by card + amount, mark it paid, tell the merchant. */
    @Transactional
    public void onBankPaymentReceived(BankPaymentReceivedEvent event) {
        if (!inbox.markProcessed(event.eventId(), BANK_CONSUMER)) {
            outcome("payments.bank.notifications", "duplicate");
            log.info("Bank notification already processed, skipping");
            return;
        }
        BigDecimal amount = Money.normalize(event.amount());
        Optional<Payment> match = payments.lockPendingMatch(event.cardNumber(), amount, event.currency());
        if (match.isEmpty()) {
            payments.insertUnmatched(event.eventId(), event.bankTransactionId(), event.cardNumber(), amount,
                    event.currency(), event.occurredAt().atOffset(ZoneOffset.UTC), event.correlationId());
            outcome("payments.bank.notifications", "unmatched");
            log.warn("Bank payment has no pending match, saved for reconciliation: bankTxId={} card={} amount={}",
                    event.bankTransactionId(), CardMask.mask(event.cardNumber()), amount);
            return;
        }
        Payment payment = match.get();
        payment.status().requireTransitionTo(PaymentStatus.PAID);
        if (!payments.markPaid(payment.id(), event.bankTransactionId())) {
            throw new IllegalStateException("Payment " + payment.id() + " changed status while locked");
        }
        notifier.notify(NotificationType.PAYMENT_SUCCEEDED, payment, null);
        timeToPay.record(Duration.between(payment.createdAt(), Instant.now()));
        outcome("payments.bank.notifications", "matched");
        log.info("Payment matched and paid: payment={} merchant={} orderId={} bankTxId={} paymentCorrelationId={}",
                payment.id(), payment.merchantId(), payment.orderId(), event.bankTransactionId(), payment.correlationId());
    }

    /** Pending payments past their TTL: release the card slot and tell the merchant. */
    @Transactional
    public int expireBatch(int limit) {
        var expired = payments.lockExpired(limit);
        for (Payment payment : expired) {
            payment.status().requireTransitionTo(PaymentStatus.EXPIRED);
            if (!payments.markExpired(payment.id())) {
                continue;
            }
            notifier.notify(NotificationType.PAYMENT_EXPIRED, payment, "Not paid within " + ttl);
            outcome("payments.expired", "expired");
            log.info("Payment expired: payment={} merchant={} orderId={} correlationId={}",
                    payment.id(), payment.merchantId(), payment.orderId(), payment.correlationId());
        }
        return expired.size();
    }

    private void outcome(String name, String outcome) {
        Counter.builder(name).tag("outcome", outcome).register(meterRegistry).increment();
    }
}
