package com.payments.common.logging;

import java.util.UUID;
import org.slf4j.MDC;

/**
 * Puts the correlation id and event id into the logging MDC, so every JSON log line of one payment
 * carries the same {@code correlationId} from the HTTP request to the merchant webhook.
 */
public final class Correlation {

    public static final String CORRELATION_ID = "correlationId";
    public static final String EVENT_ID = "eventId";
    public static final String HTTP_HEADER = "X-Correlation-Id";

    private Correlation() {
    }

    public static Scope open(String correlationId, Object eventId) {
        String previousCorrelation = MDC.get(CORRELATION_ID);
        String previousEvent = MDC.get(EVENT_ID);
        put(CORRELATION_ID, correlationId);
        put(EVENT_ID, eventId == null ? null : eventId.toString());
        return () -> {
            put(CORRELATION_ID, previousCorrelation);
            put(EVENT_ID, previousEvent);
        };
    }

    public static String current() {
        return MDC.get(CORRELATION_ID);
    }

    public static String newId() {
        return UUID.randomUUID().toString();
    }

    private static void put(String key, String value) {
        if (value == null) {
            MDC.remove(key);
        } else {
            MDC.put(key, value);
        }
    }

    @FunctionalInterface
    public interface Scope extends AutoCloseable {
        @Override
        void close();
    }
}
