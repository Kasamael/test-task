package com.payments.common.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

/**
 * Consumer-side retry: a failing record is retried in place with exponential backoff
 * (a DB hiccup, a lock conflict), then parked in {@code <topic>.DLT} so the partition keeps moving.
 * Records that can never succeed (unparsable, invalid) go to the DLT at once.
 */
@Configuration
public class KafkaErrorHandlingConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorHandlingConfig.class);

    @Bean
    public CommonErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafkaTemplate,
                                                MeterRegistry meterRegistry,
                                                @Value("${app.kafka.consumer.max-retries:5}") int maxRetries,
                                                @Value("${app.kafka.consumer.initial-backoff-ms:500}") long initialBackoffMs,
                                                @Value("${app.kafka.consumer.max-backoff-ms:10000}") long maxBackoffMs) {
        DeadLetterPublishingRecoverer dlt = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, ex) -> new TopicPartition(record.topic() + Topics.DLT_SUFFIX, -1));

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(maxRetries);
        backOff.setInitialInterval(initialBackoffMs);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(maxBackoffMs);

        DefaultErrorHandler handler = new DefaultErrorHandler((record, ex) -> {
            log.error("Event sent to DLT: topic={} partition={} offset={} eventId={} correlationId={}",
                    record.topic(), record.partition(), record.offset(),
                    EventHeaders.read(record.headers(), EventHeaders.EVENT_ID),
                    EventHeaders.read(record.headers(), EventHeaders.CORRELATION_ID), ex);
            Counter.builder("kafka.consumer.dlt")
                    .description("Records moved to a dead-letter topic")
                    .tag("topic", record.topic())
                    .register(meterRegistry)
                    .increment();
            dlt.accept(record, ex);
        }, backOff);

        handler.addNotRetryableExceptions(JsonProcessingException.class, DeserializationException.class,
                IllegalArgumentException.class);
        // Called for every failed delivery, the first one included: attempts = 1 + retries.
        handler.setRetryListeners((ConsumerRecord<?, ?> record, Exception ex, int attempt) -> {
            log.warn("Event processing failed: topic={} offset={} attempt={} eventId={} error={}",
                    record.topic(), record.offset(), attempt,
                    EventHeaders.read(record.headers(), EventHeaders.EVENT_ID), ex.toString());
            Counter.builder("kafka.consumer.failed.deliveries")
                    .description("Failed attempts to process a record (first try and retries)")
                    .tag("topic", record.topic())
                    .register(meterRegistry)
                    .increment();
        });
        return handler;
    }
}
