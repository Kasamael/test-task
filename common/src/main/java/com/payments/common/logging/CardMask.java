package com.payments.common.logging;

/** Card numbers never go to logs in full: only the first 4 and last 4 digits. */
public final class CardMask {

    private CardMask() {
    }

    public static String mask(String cardNumber) {
        if (cardNumber == null || cardNumber.length() < 8) {
            return "****";
        }
        return cardNumber.substring(0, 4) + " **** **** " + cardNumber.substring(cardNumber.length() - 4);
    }
}
