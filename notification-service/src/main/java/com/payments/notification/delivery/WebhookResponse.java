package com.payments.notification.delivery;

/** How a merchant's HTTP status is treated. */
public enum WebhookResponse {
    /** 2xx: delivered. */
    SUCCESS,
    /** 5xx, 408, 429: the merchant may recover, try again. */
    RETRYABLE,
    /** Other 4xx: our request is wrong for this merchant, retrying will not help. */
    PERMANENT;

    public static WebhookResponse classify(int status) {
        if (status >= 200 && status < 300) {
            return SUCCESS;
        }
        if (status == 408 || status == 429 || status >= 500) {
            return RETRYABLE;
        }
        return PERMANENT;
    }
}
