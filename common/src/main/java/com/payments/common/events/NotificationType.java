package com.payments.common.events;

/** What the merchant is told about a payment. */
public enum NotificationType {
    /** Step 2: here is the card to pay to. */
    CARD_ISSUED,
    /** Step 2, unhappy path: no free card for this amount right now. */
    CARD_UNAVAILABLE,
    /** Step 4: the bank confirmed the money arrived. */
    PAYMENT_SUCCEEDED,
    /** Nobody paid before the payment's TTL ran out. */
    PAYMENT_EXPIRED
}
