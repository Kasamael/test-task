package com.payments.notification.delivery;

/** The merchant answered 5xx / 408 / 429: worth trying again. */
public class RetryableWebhookException extends RuntimeException {

    private final int status;

    public RetryableWebhookException(int status) {
        super("Merchant answered HTTP " + status);
        this.status = status;
    }

    public int status() {
        return status;
    }
}
