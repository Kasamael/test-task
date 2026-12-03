package com.payments.processing.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class PaymentStatusTest {

    @Test
    void pendingPaymentCanBePaidOrExpire() {
        assertThat(PaymentStatus.PENDING.canTransitionTo(PaymentStatus.PAID)).isTrue();
        assertThat(PaymentStatus.PENDING.canTransitionTo(PaymentStatus.EXPIRED)).isTrue();
        assertThat(PaymentStatus.PENDING.canTransitionTo(PaymentStatus.REJECTED)).isFalse();
    }

    @Test
    void paidPaymentCannotBePaidAgain() {
        assertThatThrownBy(() -> PaymentStatus.PAID.requireTransitionTo(PaymentStatus.PAID))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void expiredPaymentCannotBePaid() {
        assertThatThrownBy(() -> PaymentStatus.EXPIRED.requireTransitionTo(PaymentStatus.PAID))
                .isInstanceOf(IllegalStateException.class);
    }

    @ParameterizedTest
    @EnumSource(value = PaymentStatus.class, names = {"PAID", "EXPIRED", "REJECTED"})
    void finalStatusesNeverChange(PaymentStatus finalStatus) {
        for (PaymentStatus target : PaymentStatus.values()) {
            assertThat(finalStatus.canTransitionTo(target)).as(finalStatus + " -> " + target).isFalse();
        }
    }
}
