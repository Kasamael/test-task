package com.payments.gateway.api;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;

/** Step 1 of the TZ: the merchant asks for a card to receive {@code amount}. */
public record CreatePaymentRequest(
        @NotBlank @Size(max = 64) String orderId,
        @NotNull @DecimalMin("0.01") @Digits(integer = 16, fraction = 2) BigDecimal amount,
        @Pattern(regexp = "[A-Z]{3}") String currency) {
}
