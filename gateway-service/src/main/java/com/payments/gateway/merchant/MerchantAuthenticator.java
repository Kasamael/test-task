package com.payments.gateway.merchant;

import com.payments.gateway.api.UnauthorizedException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Checks {@code X-Merchant-Id} + {@code X-Api-Key} against the stored SHA-256 hash of the key. */
@Component
public class MerchantAuthenticator {

    private final JdbcClient jdbc;

    public MerchantAuthenticator(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Merchant authenticate(String merchantId, String apiKey) {
        if (merchantId == null || apiKey == null) {
            throw new UnauthorizedException("Missing merchant credentials");
        }
        Merchant merchant = jdbc.sql("""
                        SELECT id, name, api_key_hash, callback_url FROM merchants WHERE id = :id AND active
                        """)
                .param("id", merchantId)
                .query((rs, i) -> new Merchant(rs.getString("id"), rs.getString("name"),
                        rs.getString("api_key_hash"), rs.getString("callback_url")))
                .optional()
                .orElseThrow(() -> new UnauthorizedException("Unknown or inactive merchant"));
        byte[] expected = merchant.apiKeyHash().getBytes(StandardCharsets.US_ASCII);
        byte[] actual = sha256Hex(apiKey).getBytes(StandardCharsets.US_ASCII);
        if (!MessageDigest.isEqual(expected, actual)) {
            throw new UnauthorizedException("Invalid API key");
        }
        return merchant;
    }

    private static String sha256Hex(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
