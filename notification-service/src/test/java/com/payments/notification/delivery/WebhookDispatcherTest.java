package com.payments.notification.delivery;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.payments.notification.delivery.WebhookSender.SendResult;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class WebhookDispatcherTest {

    private static final int MAX_ATTEMPTS = 3;

    private final DeliveryRepository deliveries = mock(DeliveryRepository.class);
    private final WebhookSender sender = mock(WebhookSender.class);
    private final WebhookDispatcher dispatcher = new WebhookDispatcher(deliveries, sender, new SimpleMeterRegistry(),
            50, Duration.ofSeconds(60), MAX_ATTEMPTS, Duration.ofSeconds(2), Duration.ofMinutes(5));

    @Test
    void deliveredWebhookIsMarkedDelivered() {
        Delivery delivery = delivery(0);
        when(sender.send(delivery)).thenReturn(SendResult.delivered(200));

        dispatcher.deliver(delivery);

        verify(deliveries).markDelivered(delivery.id(), 200);
    }

    @Test
    void failedWebhookIsRescheduledWithGrowingDelay() {
        Delivery first = delivery(0);
        Delivery second = delivery(1);
        when(sender.send(any())).thenReturn(SendResult.failed(503, "HTTP 503"));

        dispatcher.deliver(first);
        dispatcher.deliver(second);

        verify(deliveries).reschedule(first.id(), Duration.ofSeconds(2), true, 503, "HTTP 503");
        verify(deliveries).reschedule(second.id(), Duration.ofSeconds(4), true, 503, "HTTP 503");
        verify(deliveries, never()).markFailed(any(), any(), any());
    }

    @Test
    void lastAllowedAttemptFailingMarksTheWebhookFailed() {
        Delivery delivery = delivery(MAX_ATTEMPTS - 1);
        when(sender.send(delivery)).thenReturn(SendResult.failed(503, "HTTP 503"));

        dispatcher.deliver(delivery);

        verify(deliveries).markFailed(delivery.id(), 503, "HTTP 503");
        verify(deliveries, never()).reschedule(any(), any(), anyBoolean(), any(), any());
    }

    @Test
    void permanentRejectionIsFailedAtOnce() {
        Delivery delivery = delivery(0);
        when(sender.send(delivery)).thenReturn(SendResult.rejected(404, "HTTP 404"));

        dispatcher.deliver(delivery);

        verify(deliveries).markFailed(delivery.id(), 404, "HTTP 404");
    }

    @Test
    void openBreakerPostponesWithoutSpendingAnAttempt() {
        Delivery delivery = delivery(0);
        when(sender.send(delivery)).thenReturn(SendResult.circuitOpen(15_000));

        dispatcher.deliver(delivery);

        verify(deliveries).reschedule(eq(delivery.id()), eq(Duration.ofSeconds(15)), eq(false), any(), any());
        verify(deliveries, never()).markFailed(any(), any(), any());
    }

    private static Delivery delivery(int attemptsSoFar) {
        return new Delivery(UUID.randomUUID(), UUID.randomUUID(), "merchant-1", "CARD_ISSUED", 1,
                "http://merchant/hook", "{}", "corr-1", attemptsSoFar, Instant.now());
    }
}
