package com.payments.processing.payment;

/**
 * Payment lifecycle. Only a PENDING payment can change: it is paid or it expires. PAID, EXPIRED and REJECTED
 * are final, so money can never be matched to a payment twice or to an expired one.
 */
public enum PaymentStatus {
    PENDING,
    PAID,
    EXPIRED,
    REJECTED;

    public boolean canTransitionTo(PaymentStatus target) {
        return this == PENDING && (target == PAID || target == EXPIRED);
    }

    public void requireTransitionTo(PaymentStatus target) {
        if (!canTransitionTo(target)) {
            throw new IllegalStateException("Payment cannot go from " + this + " to " + target);
        }
    }
}
