package com.payments.processing.payment;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Runs on every replica; {@code SKIP LOCKED} in the query keeps them from expiring the same payment twice. */
@Component
public class ExpiryJob {

    private static final Logger log = LoggerFactory.getLogger(ExpiryJob.class);

    private final PaymentService paymentService;

    public ExpiryJob(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @Scheduled(fixedDelayString = "${app.payment.expiry-interval-ms:5000}")
    public void expire() {
        try {
            int count;
            do {
                count = paymentService.expireBatch(100);
            } while (count == 100);
        } catch (RuntimeException e) {
            log.error("Expiry run failed, will retry on the next tick", e);
        }
    }
}
