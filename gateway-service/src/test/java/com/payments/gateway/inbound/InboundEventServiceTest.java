package com.payments.gateway.inbound;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.payments.common.outbox.OutboxWriter;
import com.payments.gateway.inbound.InboundEventService.AcceptResult;
import com.payments.gateway.inbound.InboundEventService.InboundEvent;
import com.payments.gateway.inbound.InboundEventService.Source;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class InboundEventServiceTest {

    private final InboundEventRepository repository = mock(InboundEventRepository.class);
    private final OutboxWriter outbox = mock(OutboxWriter.class);
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final InboundEventService service =
            new InboundEventService(repository, outbox, new ObjectMapper().findAndRegisterModules(), meters);

    private final InboundEvent event = new InboundEvent(UUID.randomUUID(), Source.MERCHANT, "PaymentRequested",
            "merchant-1:order-1", "corr-1", "payment.requests.v1", "merchant-1:order-1", Map.of("orderId", "order-1"));

    @Test
    void newWebhookIsStoredAndQueuedForKafka() {
        when(repository.insertIfAbsent(eq(event.eventId()), eq("MERCHANT"), eq("PaymentRequested"),
                eq("merchant-1:order-1"), eq("corr-1"), anyString())).thenReturn(true);

        AcceptResult result = service.accept(event);

        assertThat(result.duplicate()).isFalse();
        assertThat(result.eventId()).isEqualTo(event.eventId());
        verify(outbox).write("payment.requests.v1", "merchant-1:order-1", "PaymentRequested", event.eventId(), "corr-1",
                event.payload());
        assertThat(meters.get("gateway.events.received").tag("result", "accepted").counter().count()).isEqualTo(1);
    }

    @Test
    void repeatedWebhookWithSameExternalIdIsNotQueuedAgain() {
        UUID original = UUID.randomUUID();
        when(repository.insertIfAbsent(any(), anyString(), anyString(), anyString(), anyString(), anyString())).thenReturn(false);
        when(repository.findId("MERCHANT", "merchant-1:order-1")).thenReturn(original);

        AcceptResult result = service.accept(event);

        assertThat(result.duplicate()).isTrue();
        assertThat(result.eventId()).isEqualTo(original);
        verify(outbox, never()).write(any(), any(), any(), any(), any(), any());
        assertThat(meters.get("gateway.events.received").tag("result", "duplicate").counter().count()).isEqualTo(1);
    }
}
