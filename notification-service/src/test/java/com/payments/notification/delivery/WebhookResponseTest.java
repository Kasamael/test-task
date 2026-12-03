package com.payments.notification.delivery;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class WebhookResponseTest {

    @ParameterizedTest
    @ValueSource(ints = {200, 201, 202, 204})
    void twoHundredsAreDelivered(int status) {
        assertThat(WebhookResponse.classify(status)).isEqualTo(WebhookResponse.SUCCESS);
    }

    @ParameterizedTest
    @ValueSource(ints = {500, 502, 503, 504, 408, 429})
    void serverErrorsTimeoutsAndThrottlingAreRetried(int status) {
        assertThat(WebhookResponse.classify(status)).isEqualTo(WebhookResponse.RETRYABLE);
    }

    @ParameterizedTest
    @ValueSource(ints = {400, 401, 403, 404, 409, 422, 301})
    void otherClientErrorsAreNotRetried(int status) {
        assertThat(WebhookResponse.classify(status)).isEqualTo(WebhookResponse.PERMANENT);
    }
}
