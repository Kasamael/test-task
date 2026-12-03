package com.payments.processing.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.payments.common.events.BankPaymentReceivedEvent;
import com.payments.common.events.PaymentRequestedEvent;
import com.payments.common.kafka.Topics;
import com.payments.common.logging.Correlation;
import com.payments.processing.payment.PaymentService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * One consumer group ("processing-service") for all replicas: Kafka splits partitions between them.
 * Failures propagate to the shared DefaultErrorHandler (backoff retries, then DLT).
 */
@Component
public class PaymentEventListeners {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventListeners.class);

    private final ObjectMapper objectMapper;
    private final PaymentService paymentService;

    public PaymentEventListeners(ObjectMapper objectMapper, PaymentService paymentService) {
        this.objectMapper = objectMapper;
        this.paymentService = paymentService;
    }

    @KafkaListener(id = "payment-requests", idIsGroup = false, topics = Topics.PAYMENT_REQUESTS)
    public void onPaymentRequested(ConsumerRecord<String, String> record) throws JsonProcessingException {
        PaymentRequestedEvent event = objectMapper.readValue(record.value(), PaymentRequestedEvent.class);
        try (Correlation.Scope ignored = Correlation.open(event.correlationId(), event.eventId())) {
            log.info("Consumed payment request: partition={} offset={} merchant={} orderId={}",
                    record.partition(), record.offset(), event.merchantId(), event.orderId());
            paymentService.onPaymentRequested(event);
        }
    }

    @KafkaListener(id = "bank-notifications", idIsGroup = false, topics = Topics.BANK_NOTIFICATIONS)
    public void onBankPayment(ConsumerRecord<String, String> record) throws JsonProcessingException {
        BankPaymentReceivedEvent event = objectMapper.readValue(record.value(), BankPaymentReceivedEvent.class);
        try (Correlation.Scope ignored = Correlation.open(event.correlationId(), event.eventId())) {
            log.info("Consumed bank notification: partition={} offset={} bankTxId={}",
                    record.partition(), record.offset(), event.bankTransactionId());
            paymentService.onBankPaymentReceived(event);
        }
    }
}
