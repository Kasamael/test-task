package com.payments.notification.delivery;

import java.time.Duration;

/** Delay before the next delivery attempt: base, 2x base, 4x base ... capped at {@code max}. */
public record BackoffPolicy(Duration base, Duration max) {

    public BackoffPolicy {
        if (base.isNegative() || base.isZero() || max.compareTo(base) < 0) {
            throw new IllegalArgumentException("Need 0 < base <= max, got base=" + base + " max=" + max);
        }
    }

    /** @param failedAttempts attempts made so far, 1 for the first failure */
    public Duration delayAfter(int failedAttempts) {
        if (failedAttempts < 1) {
            throw new IllegalArgumentException("failedAttempts must be >= 1");
        }
        int shift = Math.min(failedAttempts - 1, 30);
        long millis = base.toMillis() << shift;
        return millis <= 0 || millis > max.toMillis() ? max : Duration.ofMillis(millis);
    }
}
