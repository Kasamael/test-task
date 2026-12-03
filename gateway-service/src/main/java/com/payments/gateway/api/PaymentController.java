package com.payments.gateway.api;

import com.payments.common.events.PaymentRequestedEvent;
import com.payments.common.kafka.Topics;
import com.payments.common.logging.Correlation;
import com.payments.common.money.Money;
import com.payments.gateway.inbound.InboundEventService;
import com.payments.gateway.inbound.InboundEventService.AcceptResult;
import com.payments.gateway.inbound.InboundEventService.InboundEvent;
import com.payments.gateway.inbound.InboundEventService.Source;
import com.payments.gateway.merchant.Merchant;
import com.payments.gateway.merchant.MerchantAuthenticator;
import jakarta.validation.Valid;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Merchant webhook (arrow 1): "give me a card for this amount". The card itself arrives later by webhook (arrow 2). */
@RestController
@RequestMapping("/api/v1/payments")
public class PaymentController {

    private static final Logger log = LoggerFactory.getLogger(PaymentController.class);

    private final MerchantAuthenticator authenticator;
    private final InboundEventService inbound;

    public PaymentController(MerchantAuthenticator authenticator, InboundEventService inbound) {
        this.authenticator = authenticator;
        this.inbound = inbound;
    }

    @PostMapping
    public ResponseEntity<AcceptedResponse> requestCard(@RequestHeader(value = "X-Merchant-Id", required = false) String merchantId,
                                                        @RequestHeader(value = "X-Api-Key", required = false) String apiKey,
                                                        @Valid @RequestBody CreatePaymentRequest request) {
        Merchant merchant = authenticator.authenticate(merchantId, apiKey);
        UUID eventId = UUID.randomUUID();
        String correlationId = Correlation.current();
        try (Correlation.Scope ignored = Correlation.open(correlationId, eventId)) {
            log.info("Payment request received: merchant={} orderId={} amount={}",
                    merchant.id(), request.orderId(), request.amount());
            PaymentRequestedEvent event = new PaymentRequestedEvent(eventId, correlationId, merchant.id(),
                    request.orderId(), Money.normalize(request.amount()), request.currency() == null ? "RUB" : request.currency(),
                    merchant.callbackUrl(), Instant.now());
            String key = merchant.id() + ":" + request.orderId();
            AcceptResult result = inbound.accept(new InboundEvent(eventId, Source.MERCHANT, PaymentRequestedEvent.TYPE,
                    key, correlationId, Topics.PAYMENT_REQUESTS, key, event));
            return response(result, correlationId);
        }
    }

    static ResponseEntity<AcceptedResponse> response(AcceptResult result, String correlationId) {
        return result.duplicate()
                ? ResponseEntity.ok(new AcceptedResponse(result.eventId(), correlationId, "DUPLICATE"))
                : ResponseEntity.status(HttpStatus.ACCEPTED).body(new AcceptedResponse(result.eventId(), correlationId, "ACCEPTED"));
    }
}
