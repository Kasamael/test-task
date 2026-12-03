package com.payments.common.money;

import java.math.BigDecimal;
import java.math.RoundingMode;

/**
 * Amounts are kopecks-exact: always scale 2, so 1000, 1000.0 and 1000.00 are the same value
 * for {@code equals}, for map keys and for the card + amount match. More than 2 decimals is rejected, never rounded.
 */
public final class Money {

    public static final int SCALE = 2;

    private Money() {
    }

    public static BigDecimal normalize(BigDecimal amount) {
        if (amount == null) {
            throw new IllegalArgumentException("Amount is required");
        }
        try {
            return amount.setScale(SCALE, RoundingMode.UNNECESSARY);
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException("Amount has more than " + SCALE + " decimals: " + amount.toPlainString(), e);
        }
    }
}
