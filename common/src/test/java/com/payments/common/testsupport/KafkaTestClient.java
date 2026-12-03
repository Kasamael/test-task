package com.payments.common.testsupport;

import org.awaitility.Awaitility;

import com.payments.common.kafka.EventHeaders;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** Plays the other side of Kafka in tests: publishes events and waits for the ones the service produces. */
public final class KafkaTestClient implements AutoCloseable {

    private final KafkaProducer<String, String> producer;
    private final KafkaConsumer<String, String> consumer;
    private final List<ConsumerRecord<String, String>> seen = new CopyOnWriteArrayList<>();

    public KafkaTestClient(String bootstrapServers, String... topics) {
        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producer = new KafkaProducer<>(producerProps);

        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumer = new KafkaConsumer<>(consumerProps);
        if (topics.length > 0) {
            consumer.subscribe(List.of(topics));
        }
    }

    /** Publishes like the outbox relay does: JSON value plus event headers. */
    public void send(String topic, String key, String value, UUID eventId, String eventType, String correlationId) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        EventHeaders.write(record.headers(), EventHeaders.EVENT_ID, eventId == null ? null : eventId.toString());
        EventHeaders.write(record.headers(), EventHeaders.EVENT_TYPE, eventType);
        EventHeaders.write(record.headers(), EventHeaders.CORRELATION_ID, correlationId);
        try {
            producer.send(record).get();
        } catch (Exception e) {
            throw new IllegalStateException("Test publish failed", e);
        }
    }

    /** Waits for the first record (seen now or earlier) that matches. */
    public ConsumerRecord<String, String> await(Predicate<ConsumerRecord<String, String>> matcher, Duration timeout) {
        return Awaitility.await().atMost(timeout).pollInterval(Duration.ofMillis(50)).until(() -> {
            consumer.poll(Duration.ofMillis(200)).forEach(seen::add);
            return seen.stream().filter(matcher).findFirst().orElse(null);
        }, record -> record != null);
    }

    public List<ConsumerRecord<String, String>> matching(Predicate<ConsumerRecord<String, String>> matcher) {
        consumer.poll(Duration.ofMillis(200)).forEach(seen::add);
        return seen.stream().filter(matcher).toList();
    }

    public static Predicate<ConsumerRecord<String, String>> header(String name, String value) {
        return record -> value.equals(EventHeaders.read(record.headers(), name));
    }

    public static Map<String, String> headers(ConsumerRecord<String, String> record) {
        Map<String, String> result = new java.util.HashMap<>();
        record.headers().forEach(h -> result.put(h.key(), new String(h.value(), java.nio.charset.StandardCharsets.UTF_8)));
        return result;
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(2));
        consumer.close(Duration.ofSeconds(2));
    }
}
