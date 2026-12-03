package com.payments.gateway.merchant;

public record Merchant(String id, String name, String apiKeyHash, String callbackUrl) {
}
