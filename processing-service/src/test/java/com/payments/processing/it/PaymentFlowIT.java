package com.payments.processing.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.payments.common.events.BankPaymentReceivedEvent;
import com.payments.common.events.MerchantNotificationEvent;
import com.payments.common.events.NotificationType;
import com.payments.common.events.PaymentRequestedEvent;
import com.payments.common.kafka.EventHeaders;
import com.payments.common.kafka.Topics;
import com.payments.common.testsupport.KafkaTestClient;
import com.payments.processing.payment.PaymentService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.dao.DuplicateKeyException;

class PaymentFlowIT extends ProcessingIntegrationTest {

    @Autowired
    PaymentService paymentService;
    @Autowired
    MeterRegistry meterRegistry;
    @Autowired
    TestRestTemplate rest;

    @Test
    void requestCreatesPendingPaymentAndCardIssuedEvent() {
        PaymentRequestedEvent request = request(uniqueAmount());

        publish(request);

        MerchantNotificationEvent issued = awaitNotification(request.eventId(), NotificationType.CARD_ISSUED);
        assertThat(issued.cardNumber()).matches("\\d{16}");
        assertThat(issued.sequence()).isEqualTo(1);
        assertThat(issued.correlationId()).isEqualTo(request.correlationId());
        assertThat(status(request.eventId())).isEqualTo("PENDING");
        assertThat(jdbc.sql("SELECT card_number FROM payments WHERE id = :id").param("id", request.eventId())
                .query(String.class).single()).isEqualTo(issued.cardNumber());

        assertThat(rest.getForObject("/actuator/prometheus", String.class))
                .contains("payments_requests_total{")
                .contains("outcome=\"card_issued\"");
    }

    @Test
    void bankNotificationWithSameCardAndAmountMarksThePaymentPaid() {
        BigDecimal amount = uniqueAmount();
        PaymentRequestedEvent request = request(amount);
        publish(request);
        String card = awaitNotification(request.eventId(), NotificationType.CARD_ISSUED).cardNumber();

        // Same money written differently (1000 vs 1000.00) must still match.
        BankPaymentReceivedEvent bank = bank(card, amount.setScale(2));
        publish(bank);

        MerchantNotificationEvent paid = awaitNotification(request.eventId(), NotificationType.PAYMENT_SUCCEEDED);
        assertThat(paid.sequence()).isEqualTo(2);
        assertThat(status(request.eventId())).isEqualTo("PAID");
        assertThat(jdbc.sql("SELECT bank_transaction_id FROM payments WHERE id = :id").param("id", request.eventId())
                .query(String.class).single()).isEqualTo(bank.bankTransactionId());
    }

    @Test
    void bankNotificationWithoutPendingPaymentIsKeptAsUnmatched() {
        BankPaymentReceivedEvent bank = bank("2200000000000012", uniqueAmount());

        publish(bank);

        await().atMost(Duration.ofSeconds(20)).until(() -> jdbc.sql(
                        "SELECT count(*) FROM unmatched_bank_payments WHERE bank_transaction_id = :tx")
                .param("tx", bank.bankTransactionId()).query(Long.class).single() == 1);
    }

    @Test
    void moneyArrivingForAnAlreadyPaidPaymentIsNotMatchedAgain() {
        BigDecimal amount = uniqueAmount();
        PaymentRequestedEvent request = request(amount);
        publish(request);
        String card = awaitNotification(request.eventId(), NotificationType.CARD_ISSUED).cardNumber();
        publish(bank(card, amount));
        awaitNotification(request.eventId(), NotificationType.PAYMENT_SUCCEEDED);

        BankPaymentReceivedEvent again = bank(card, amount);
        publish(again);

        await().atMost(Duration.ofSeconds(20)).until(() -> jdbc.sql(
                        "SELECT count(*) FROM unmatched_bank_payments WHERE bank_transaction_id = :tx")
                .param("tx", again.bankTransactionId()).query(Long.class).single() == 1);
        assertThat(status(request.eventId())).isEqualTo("PAID");
    }

    @Test
    void sameMessageDeliveredTwiceIsAppliedOnce() {
        PaymentRequestedEvent request = request(uniqueAmount());
        double duplicatesBefore = duplicates();

        publish(request);
        publish(request);

        awaitNotification(request.eventId(), NotificationType.CARD_ISSUED);
        await().atMost(Duration.ofSeconds(20)).until(() -> duplicates() > duplicatesBefore);
        assertThat(jdbc.sql("SELECT count(*) FROM processed_events WHERE event_id = :id")
                .param("id", request.eventId()).query(Long.class).single()).isEqualTo(1);
        assertThat(jdbc.sql("SELECT count(*) FROM outbox_events WHERE msg_key = :key")
                .param("key", request.eventId().toString()).query(Long.class).single()).isEqualTo(1);
    }

    @Test
    void parallelRequestsForTheSameAmountGetDifferentCards() throws Exception {
        BigDecimal amount = uniqueAmount();
        int parallel = 8;
        CountDownLatch start = new CountDownLatch(1);
        List<CompletableFuture<Void>> done = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(parallel)) {
            for (int i = 0; i < parallel; i++) {
                PaymentRequestedEvent request = request(amount);
                done.add(CompletableFuture.runAsync(() -> {
                    awaitQuietly(start);
                    processLikeTheConsumer(request);
                }, pool));
            }
            start.countDown();
            CompletableFuture.allOf(done.toArray(CompletableFuture[]::new)).get();
        }

        var row = jdbc.sql("""
                        SELECT count(*) AS payments, count(DISTINCT card_id) AS cards
                        FROM payments WHERE amount = :amount AND status = 'PENDING'
                        """)
                .param("amount", amount)
                .query((rs, i) -> new long[] {rs.getLong("payments"), rs.getLong("cards")})
                .single();
        assertThat(row[0]).isEqualTo(parallel);
        assertThat(row[1]).as("each pending payment of one amount has its own card").isEqualTo(parallel);
    }

    @Test
    void unreadableMessageGoesToTheDeadLetterTopicAtOnce() {
        UUID eventId = UUID.randomUUID();
        double failuresBefore = failedDeliveries();

        kafka.send(Topics.PAYMENT_REQUESTS, "garbage", "this is not json", eventId, "PaymentRequested", "corr-garbage");

        ConsumerRecord<String, String> dead = kafka.await(r -> r.topic().endsWith(Topics.DLT_SUFFIX)
                && eventId.toString().equals(EventHeaders.read(r.headers(), EventHeaders.EVENT_ID)), Duration.ofSeconds(30));
        assertThat(dead.value()).isEqualTo("this is not json");
        assertThat(KafkaTestClient.headers(dead).get("kafka_dlt-exception-cause-fqcn")).contains("JsonParseException");
        assertThat(failedDeliveries() - failuresBefore).as("one attempt, no retries").isEqualTo(1);
    }

    @Test
    void messageThatKeepsFailingIsRetriedThenSentToTheDeadLetterTopic() {
        // Valid JSON, but the payment cannot be stored (currency is NOT NULL): a failure retrying does not fix.
        PaymentRequestedEvent broken = new PaymentRequestedEvent(UUID.randomUUID(), "corr-broken", "merchant-it",
                "order-" + UUID.randomUUID(), uniqueAmount(), null, "http://merchant/hook", java.time.Instant.now());
        double failuresBefore = failedDeliveries();

        publish(broken);

        kafka.await(r -> r.topic().endsWith(Topics.DLT_SUFFIX)
                && broken.eventId().toString().equals(EventHeaders.read(r.headers(), EventHeaders.EVENT_ID)), Duration.ofSeconds(30));
        assertThat(failedDeliveries() - failuresBefore).as("first attempt + 2 retries").isEqualTo(3);
        assertThat(status(broken.eventId())).isNull();
    }

    /** What the Kafka error handler does on a lost race for a card: run the same event again. */
    private void processLikeTheConsumer(PaymentRequestedEvent request) {
        for (int attempt = 1; ; attempt++) {
            try {
                paymentService.onPaymentRequested(request);
                return;
            } catch (DuplicateKeyException e) {
                if (attempt == 10) {
                    throw e;
                }
            }
        }
    }

    private double duplicates() {
        Counter counter = meterRegistry.find("payments.requests").tag("outcome", "duplicate").counter();
        return counter == null ? 0 : counter.count();
    }

    private double failedDeliveries() {
        Counter counter = meterRegistry.find("kafka.consumer.failed.deliveries").tag("topic", Topics.PAYMENT_REQUESTS).counter();
        return counter == null ? 0 : counter.count();
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
