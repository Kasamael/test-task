package com.payments.common.kafka;

import java.util.List;

public final class Topics {

    public static final String PAYMENT_REQUESTS = "payment.requests.v1";
    public static final String BANK_NOTIFICATIONS = "bank.notifications.v1";
    public static final String MERCHANT_NOTIFICATIONS = "merchant.notifications.v1";

    public static final String DLT_SUFFIX = ".DLT";

    public static final List<String> ALL = List.of(PAYMENT_REQUESTS, BANK_NOTIFICATIONS, MERCHANT_NOTIFICATIONS);

    private Topics() {
    }
}
