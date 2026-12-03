package com.payments.notification.delivery;

/** The merchant answered with a 4xx that retrying will not fix. Not counted against the circuit breaker. */
public class PermanentWebhookException extends RuntimeException {

    private final int status;

    public PermanentWebhookException(int status) {
        super("Merchant rejected webhook with HTTP " + status);
        this.status = status;
    }

    public int status() {
        return status;
    }
}
