package com.payments.notification.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.payments.common.events.MerchantNotificationEvent;
import com.payments.common.kafka.Topics;
import com.payments.common.logging.Correlation;
import com.payments.notification.delivery.DeliveryRepository;
import com.payments.notification.delivery.MerchantWebhook;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Only stores the notification as a delivery task: the HTTP call happens in {@code WebhookDispatcher}.
 * So a slow or dead merchant never blocks the Kafka partition, and retries survive restarts.
 */
@Component
public class MerchantNotificationListener {

    private static final Logger log = LoggerFactory.getLogger(MerchantNotificationListener.class);

    private final ObjectMapper objectMapper;
    private final DeliveryRepository deliveries;
    private final MeterRegistry meterRegistry;

    public MerchantNotificationListener(ObjectMapper objectMapper, DeliveryRepository deliveries, MeterRegistry meterRegistry) {
        this.objectMapper = objectMapper;
        this.deliveries = deliveries;
        this.meterRegistry = meterRegistry;
    }

    @KafkaListener(id = "merchant-notifications", idIsGroup = false, topics = Topics.MERCHANT_NOTIFICATIONS)
    public void onNotification(ConsumerRecord<String, String> record) throws JsonProcessingException {
        MerchantNotificationEvent event = objectMapper.readValue(record.value(), MerchantNotificationEvent.class);
        try (Correlation.Scope ignored = Correlation.open(event.correlationId(), event.eventId())) {
            boolean queued = deliveries.enqueue(event.eventId(), event.paymentId(), event.merchantId(),
                    event.type().name(), event.sequence(), event.callbackUrl(),
                    objectMapper.writeValueAsString(MerchantWebhook.from(event)), event.correlationId());
            Counter.builder("webhook.enqueued")
                    .tag("type", event.type().name())
                    .tag("result", queued ? "queued" : "duplicate")
                    .register(meterRegistry)
                    .increment();
            log.info("Merchant notification {}: type={} payment={} seq={} partition={} offset={}",
                    queued ? "queued for delivery" : "already queued, skipped", event.type(), event.paymentId(),
                    event.sequence(), record.partition(), record.offset());
        }
    }
}
