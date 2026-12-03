package com.payments.mock;

import com.fasterxml.jackson.databind.JsonNode;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Plays the merchant: stores every webhook it receives and can be told to answer 503 for a share of calls
 * (per merchant id), to show retries and the circuit breaker at work.
 */
@SpringBootApplication
@RestController
public class MerchantMockApplication {

    private static final Logger log = LoggerFactory.getLogger(MerchantMockApplication.class);

    private final Map<String, List<JsonNode>> receivedByOrder = new ConcurrentHashMap<>();
    private final Map<String, Double> failureRate = new ConcurrentHashMap<>();
    private final MeterRegistry meterRegistry;

    public MerchantMockApplication(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }

    public static void main(String[] args) {
        SpringApplication.run(MerchantMockApplication.class, args);
    }

    @PostMapping("/webhooks")
    public ResponseEntity<Void> receive(@RequestHeader(value = "X-Correlation-Id", required = false) String correlationId,
                                        @RequestBody JsonNode body) {
        String merchantId = body.path("merchantId").asText();
        String type = body.path("type").asText();
        MDC.put("correlationId", correlationId);
        try {
            if (ThreadLocalRandom.current().nextDouble() < failureRate.getOrDefault(merchantId, 0.0)) {
                meterRegistry.counter("mock.webhooks", "merchant", merchantId, "type", type, "answer", "503").increment();
                log.warn("Simulated outage, answering 503: merchant={} type={} orderId={}",
                        merchantId, type, body.path("orderId").asText());
                return ResponseEntity.status(503).build();
            }
            String key = merchantId + ":" + body.path("orderId").asText();
            receivedByOrder.computeIfAbsent(key, k -> new CopyOnWriteArrayList<>()).add(body);
            meterRegistry.counter("mock.webhooks", "merchant", merchantId, "type", type, "answer", "200").increment();
            log.info("Webhook received: merchant={} type={} orderId={} status={}",
                    merchantId, type, body.path("orderId").asText(), body.path("status").asText());
            return ResponseEntity.ok().build();
        } finally {
            MDC.remove("correlationId");
        }
    }

    /** What the merchant got for an order, in arrival order. Used by the demo script. */
    @GetMapping("/webhooks")
    public List<JsonNode> received(@RequestParam String merchantId, @RequestParam String orderId) {
        return receivedByOrder.getOrDefault(merchantId + ":" + orderId, List.of());
    }

    /** {@code rate} = share of calls answered with 503, from 0.0 to 1.0. */
    @PutMapping("/admin/failure-rate")
    public Map<String, Double> setFailureRate(@RequestParam String merchantId, @RequestParam double rate) {
        failureRate.put(merchantId, Math.max(0.0, Math.min(1.0, rate)));
        log.warn("Failure rate for merchant {} set to {}", merchantId, rate);
        return failureRate;
    }
}
