package com.payments.common.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.payments.common.kafka.EventHeaders;
import com.payments.common.outbox.OutboxRepository.OutboxRow;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class OutboxRelayTest {

    private final OutboxRepository outbox = mock(OutboxRepository.class);
    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
    private final CircuitBreakerRegistry circuitBreakers = CircuitBreakerRegistry.ofDefaults();
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final OutboxRelay relay = new OutboxRelay(outbox, new TransactionTemplate(mock(PlatformTransactionManager.class)),
            kafka, circuitBreakers, meters, 100, 200);

    private final OutboxRow first = row("first");
    private final OutboxRow second = row("second");

    @Test
    void publishedRowIsMarkedAndCarriesEventHeaders() {
        when(outbox.lockUnpublished(100)).thenReturn(List.of(first));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(ok());

        assertThat(relay.relay()).isEqualTo(1);

        verify(outbox).markPublished(first.id());
        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> sent = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(sent.capture());
        assertThat(sent.getValue().key()).isEqualTo("key-first");
        assertThat(EventHeaders.read(sent.getValue().headers(), EventHeaders.CORRELATION_ID)).isEqualTo("corr-first");
        assertThat(EventHeaders.read(sent.getValue().headers(), EventHeaders.EVENT_ID)).isEqualTo(first.id().toString());
        assertThat(meters.get("outbox.events.published").counter().count()).isEqualTo(1);
    }

    @Test
    void whenKafkaFailsTheRowIsNotMarkedPublished() {
        when(outbox.lockUnpublished(100)).thenReturn(List.of(first));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.failedFuture(new KafkaException("broker down")));

        assertThat(relay.relay()).isZero();

        verify(outbox, never()).markPublished(any());
        verify(outbox).markFailed(eq(first.id()), contains("broker down"));
    }

    @Test
    void whenKafkaDoesNotAnswerInTimeTheRowIsNotMarkedPublished() {
        when(outbox.lockUnpublished(100)).thenReturn(List.of(first));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(new CompletableFuture<>());

        assertThat(relay.relay()).isZero();

        verify(outbox, never()).markPublished(any());
        verify(outbox).markFailed(eq(first.id()), contains("TimeoutException"));
    }

    @Test
    void aFailureStopsTheBatchSoLaterEventsDoNotOvertakeIt() {
        when(outbox.lockUnpublished(100)).thenReturn(List.of(first, second));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.failedFuture(new KafkaException("down")));

        relay.relay();

        verify(kafka, times(1)).send(any(ProducerRecord.class));
        verify(outbox, never()).markFailed(eq(second.id()), anyString());
    }

    @Test
    void whenTheCircuitIsOpenNothingIsSentAndNothingIsMarked() {
        circuitBreakers.circuitBreaker("kafka-publisher").transitionToForcedOpenState();
        when(outbox.lockUnpublished(100)).thenReturn(List.of(first, second));

        assertThat(relay.relay()).isZero();

        verify(kafka, never()).send(any(ProducerRecord.class));
        verify(outbox, never()).markPublished(any());
        verify(outbox, never()).markFailed(any(), anyString());
    }

    private static OutboxRow row(String name) {
        return new OutboxRow(UUID.randomUUID(), "topic", "key-" + name, "Type", "corr-" + name, "{}");
    }

    private static CompletableFuture<SendResult<String, String>> ok() {
        return CompletableFuture.completedFuture(null);
    }
}
