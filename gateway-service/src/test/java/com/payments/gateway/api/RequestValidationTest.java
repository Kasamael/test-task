package com.payments.gateway.api;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class RequestValidationTest {

    private static jakarta.validation.ValidatorFactory factory;
    private static Validator validator;

    @BeforeAll
    static void setUp() {
        factory = Validation.buildDefaultValidatorFactory();
        validator = factory.getValidator();
    }

    @AfterAll
    static void tearDown() {
        factory.close();
    }

    @Test
    void validMerchantRequestPasses() {
        assertThat(validator.validate(new CreatePaymentRequest("order-1", new BigDecimal("1500.00"), "RUB"))).isEmpty();
        assertThat(validator.validate(new CreatePaymentRequest("order-1", new BigDecimal("1500"), null))).isEmpty();
    }

    @Test
    void merchantRequestNeedsOrderIdAndPositiveAmount() {
        assertThat(invalidFields(new CreatePaymentRequest(" ", new BigDecimal("10"), "RUB"))).containsExactly("orderId");
        assertThat(invalidFields(new CreatePaymentRequest("o", BigDecimal.ZERO, "RUB"))).containsExactly("amount");
        assertThat(invalidFields(new CreatePaymentRequest("o", new BigDecimal("-5"), "RUB"))).containsExactly("amount");
        assertThat(invalidFields(new CreatePaymentRequest("o", null, "RUB"))).containsExactly("amount");
    }

    @Test
    void merchantRequestRejectsFractionsOfAKopeckAndBadCurrency() {
        assertThat(invalidFields(new CreatePaymentRequest("o", new BigDecimal("10.001"), "RUB"))).containsExactly("amount");
        assertThat(invalidFields(new CreatePaymentRequest("o", new BigDecimal("10"), "rub"))).containsExactly("currency");
        assertThat(invalidFields(new CreatePaymentRequest("o".repeat(65), new BigDecimal("10"), "RUB"))).containsExactly("orderId");
    }

    @Test
    void validBankNotificationPasses() {
        assertThat(validator.validate(bank("2200000000000012", new BigDecimal("1500.00"), Instant.now()))).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "2200 0000 0000 0012", "22000000000000", "220000000000001X", "22000000000000000000"})
    void bankNotificationRejectsMalformedCardNumbers(String card) {
        assertThat(invalidFields(bank(card, new BigDecimal("10"), Instant.now()))).contains("cardNumber");
    }

    @Test
    void bankNotificationNeedsAmountAndTime() {
        assertThat(invalidFields(bank("2200000000000012", null, Instant.now()))).containsExactly("amount");
        assertThat(invalidFields(bank("2200000000000012", new BigDecimal("10"), null))).containsExactly("occurredAt");
    }

    private static BankNotificationRequest bank(String card, BigDecimal amount, Instant occurredAt) {
        return new BankNotificationRequest("tx-1", card, amount, "RUB", occurredAt);
    }

    private static <T> Set<String> invalidFields(T request) {
        Set<ConstraintViolation<T>> violations = validator.validate(request);
        return violations.stream().map(v -> v.getPropertyPath().toString()).collect(Collectors.toSet());
    }
}
