package com.payments.processing.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.payments.common.events.BankPaymentReceivedEvent;
import com.payments.common.events.NotificationType;
import com.payments.common.events.PaymentRequestedEvent;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class PaymentServiceTest {

    private static final Duration TTL = Duration.ofMinutes(15);
    private static final Card CARD = new Card(7, "2200000000000012");

    private final PaymentRepository payments = mock(PaymentRepository.class);
    private final CardRepository cards = mock(CardRepository.class);
    private final InboxRepository inbox = mock(InboxRepository.class);
    private final MerchantNotifier notifier = mock(MerchantNotifier.class);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final PaymentService service = new PaymentService(payments, cards, inbox, notifier, meters, TTL);

    // ---------------------------------------------------------------- card issuing

    @Test
    void freeCardIsReservedAndMerchantGetsItsNumber() {
        PaymentRequestedEvent event = request("1500");
        when(inbox.markProcessed(event.eventId(), "payment-requests")).thenReturn(true);
        when(cards.lockFreeCardFor(new BigDecimal("1500.00"), true)).thenReturn(Optional.of(CARD));

        service.onPaymentRequested(event);

        verify(payments).insertPending(event.eventId(), "merchant-1", "order-1", new BigDecimal("1500.00"), "RUB",
                CARD, "http://merchant/hook", "corr-1", TTL);
        verify(cards).markUsed(CARD.id());
        verify(notifier).notify(NotificationType.CARD_ISSUED, event.eventId(), "merchant-1", "order-1",
                new BigDecimal("1500.00"), "RUB", CARD.cardNumber(), "http://merchant/hook", "corr-1", null);
    }

    @Test
    void whenFreeCardsAreOnlyLockedByParallelRequestsItWaitsForThem() {
        PaymentRequestedEvent event = request("1500");
        when(inbox.markProcessed(any(), any())).thenReturn(true);
        when(cards.lockFreeCardFor(new BigDecimal("1500.00"), true)).thenReturn(Optional.empty());
        when(cards.lockFreeCardFor(new BigDecimal("1500.00"), false)).thenReturn(Optional.of(CARD));

        service.onPaymentRequested(event);

        verify(payments).insertPending(any(), any(), any(), any(), any(), eq(CARD), any(), any(), any());
    }

    @Test
    void withoutFreeCardThePaymentIsRejectedAndMerchantIsTold() {
        PaymentRequestedEvent event = request("1500");
        when(inbox.markProcessed(any(), any())).thenReturn(true);
        when(cards.lockFreeCardFor(any(), anyBoolean())).thenReturn(Optional.empty());

        service.onPaymentRequested(event);

        verify(payments).insertRejected(event.eventId(), "merchant-1", "order-1", new BigDecimal("1500.00"), "RUB",
                "http://merchant/hook", "corr-1");
        verify(payments, never()).insertPending(any(), any(), any(), any(), any(), any(), any(), any(), any());
        verify(notifier).notify(eq(NotificationType.CARD_UNAVAILABLE), eq(event.eventId()), any(), any(), any(), any(),
                isNull(), any(), any(), any());
    }

    @Test
    void alreadyProcessedRequestChangesNothing() {
        PaymentRequestedEvent event = request("1500");
        when(inbox.markProcessed(event.eventId(), "payment-requests")).thenReturn(false);

        service.onPaymentRequested(event);

        verifyNoInteractions(cards, payments, notifier);
        assertThat(meters.get("payments.requests").tag("outcome", "duplicate").counter().count()).isEqualTo(1);
    }

    // ---------------------------------------------------------------- matching

    @Test
    void bankAmountIsMatchedExactlyWhateverItsScale() {
        BankPaymentReceivedEvent bank = bank("1000");
        Payment pending = pending(new BigDecimal("1000.00"));
        when(inbox.markProcessed(bank.eventId(), "bank-notifications")).thenReturn(true);
        when(payments.lockPendingMatch(CARD.cardNumber(), new BigDecimal("1000.00"), "RUB")).thenReturn(Optional.of(pending));
        when(payments.markPaid(pending.id(), "bank-tx-1")).thenReturn(true);

        service.onBankPaymentReceived(bank);

        verify(payments).markPaid(pending.id(), "bank-tx-1");
        verify(notifier).notify(NotificationType.PAYMENT_SUCCEEDED, pending, null);
    }

    @Test
    void moneyWithoutPendingPaymentIsKeptForReconciliation() {
        BankPaymentReceivedEvent bank = bank("1000");
        when(inbox.markProcessed(any(), any())).thenReturn(true);
        // Paid and expired payments are not PENDING, so the lookup does not return them.
        when(payments.lockPendingMatch(any(), any(), any())).thenReturn(Optional.empty());

        service.onBankPaymentReceived(bank);

        verify(payments).insertUnmatched(eq(bank.eventId()), eq("bank-tx-1"), eq(CARD.cardNumber()),
                eq(new BigDecimal("1000.00")), eq("RUB"), any(), eq("corr-bank"));
        verify(payments, never()).markPaid(any(), any());
        verifyNoInteractions(notifier);
    }

    @Test
    void paymentThatStoppedBeingPendingIsNotPaidTwice() {
        BankPaymentReceivedEvent bank = bank("1000");
        Payment pending = pending(new BigDecimal("1000.00"));
        when(inbox.markProcessed(any(), any())).thenReturn(true);
        when(payments.lockPendingMatch(any(), any(), any())).thenReturn(Optional.of(pending));
        when(payments.markPaid(pending.id(), "bank-tx-1")).thenReturn(false);

        assertThatThrownBy(() -> service.onBankPaymentReceived(bank)).isInstanceOf(IllegalStateException.class);
        verifyNoInteractions(notifier);
    }

    @Test
    void bankAmountWithFractionOfAKopeckIsRejected() {
        when(inbox.markProcessed(any(), any())).thenReturn(true);

        assertThatThrownBy(() -> service.onBankPaymentReceived(bank("10.001")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ---------------------------------------------------------------- expiry

    @Test
    void expiredPaymentsAreClosedAndMerchantIsTold() {
        Payment pending = pending(new BigDecimal("500.00"));
        when(payments.lockExpired(100)).thenReturn(List.of(pending));
        when(payments.markExpired(pending.id())).thenReturn(true);

        assertThat(service.expireBatch(100)).isEqualTo(1);

        verify(notifier).notify(eq(NotificationType.PAYMENT_EXPIRED), eq(pending), any());
    }

    // ---------------------------------------------------------------- helpers

    private static PaymentRequestedEvent request(String amount) {
        return new PaymentRequestedEvent(UUID.randomUUID(), "corr-1", "merchant-1", "order-1", new BigDecimal(amount),
                "RUB", "http://merchant/hook", Instant.now());
    }

    private static BankPaymentReceivedEvent bank(String amount) {
        return new BankPaymentReceivedEvent(UUID.randomUUID(), "corr-bank", "bank-tx-1", CARD.cardNumber(),
                new BigDecimal(amount), "RUB", Instant.now(), Instant.now());
    }

    private static Payment pending(BigDecimal amount) {
        return new Payment(UUID.randomUUID(), "merchant-1", "order-1", amount, "RUB", CARD.cardNumber(),
                PaymentStatus.PENDING, "http://merchant/hook", "corr-1", Instant.now().minusSeconds(30));
    }
}
