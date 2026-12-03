package com.payments.gateway.api;

import com.payments.common.events.BankPaymentReceivedEvent;
import com.payments.common.kafka.Topics;
import com.payments.common.logging.CardMask;
import com.payments.common.logging.Correlation;
import com.payments.common.money.Money;
import com.payments.gateway.inbound.InboundEventService;
import com.payments.gateway.inbound.InboundEventService.InboundEvent;
import com.payments.gateway.inbound.InboundEventService.Source;
import jakarta.validation.Valid;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Bank webhook (arrow 3): money arrived on one of our cards. */
@RestController
@RequestMapping("/api/v1/bank/notifications")
public class BankNotificationController {

    private static final Logger log = LoggerFactory.getLogger(BankNotificationController.class);

    private final InboundEventService inbound;
    private final byte[] bankToken;

    public BankNotificationController(InboundEventService inbound, @Value("${app.bank.token}") String bankToken) {
        this.inbound = inbound;
        this.bankToken = bankToken.getBytes(StandardCharsets.UTF_8);
    }

    @PostMapping
    public ResponseEntity<AcceptedResponse> paymentReceived(@RequestHeader(value = "X-Bank-Token", required = false) String token,
                                                            @Valid @RequestBody BankNotificationRequest request) {
        if (token == null || !MessageDigest.isEqual(bankToken, token.getBytes(StandardCharsets.UTF_8))) {
            throw new UnauthorizedException("Invalid bank token");
        }
        UUID eventId = UUID.randomUUID();
        String correlationId = Correlation.current();
        try (Correlation.Scope ignored = Correlation.open(correlationId, eventId)) {
            log.info("Bank notification received: bankTxId={} card={} amount={}",
                    request.bankTransactionId(), CardMask.mask(request.cardNumber()), request.amount());
            BankPaymentReceivedEvent event = new BankPaymentReceivedEvent(eventId, correlationId,
                    request.bankTransactionId(), request.cardNumber(), Money.normalize(request.amount()),
                    request.currency() == null ? "RUB" : request.currency(), request.occurredAt(), Instant.now());
            // Keyed by card: notifications for one card are handled in order by one consumer.
            var result = inbound.accept(new InboundEvent(eventId, Source.BANK, BankPaymentReceivedEvent.TYPE,
                    request.bankTransactionId(), correlationId, Topics.BANK_NOTIFICATIONS, request.cardNumber(), event));
            return PaymentController.response(result, correlationId);
        }
    }
}
