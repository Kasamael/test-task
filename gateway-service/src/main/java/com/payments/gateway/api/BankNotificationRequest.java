package com.payments.gateway.api;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;
import java.time.Instant;

/** Step 3 of the TZ: the bank reports money arriving on one of our cards. */
public record BankNotificationRequest(
        @NotBlank @Size(max = 100) String bankTransactionId,
        @NotBlank @Pattern(regexp = "\\d{16,19}") String cardNumber,
        @NotNull @DecimalMin("0.01") @Digits(integer = 16, fraction = 2) BigDecimal amount,
        @Pattern(regexp = "[A-Z]{3}") String currency,
        @NotNull Instant occurredAt) {
}
