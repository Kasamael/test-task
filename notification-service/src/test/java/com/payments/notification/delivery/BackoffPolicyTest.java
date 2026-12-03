package com.payments.notification.delivery;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class BackoffPolicyTest {

    private final BackoffPolicy policy = new BackoffPolicy(Duration.ofSeconds(2), Duration.ofMinutes(5));

    @Test
    void delayDoublesWithEveryFailure() {
        assertThat(policy.delayAfter(1)).isEqualTo(Duration.ofSeconds(2));
        assertThat(policy.delayAfter(2)).isEqualTo(Duration.ofSeconds(4));
        assertThat(policy.delayAfter(3)).isEqualTo(Duration.ofSeconds(8));
        assertThat(policy.delayAfter(4)).isEqualTo(Duration.ofSeconds(16));
    }

    @Test
    void delayIsCappedAndNeverOverflows() {
        assertThat(policy.delayAfter(8)).isEqualTo(Duration.ofSeconds(256));
        assertThat(policy.delayAfter(9)).isEqualTo(Duration.ofMinutes(5));
        assertThat(policy.delayAfter(1_000)).isEqualTo(Duration.ofMinutes(5));
    }

    @Test
    void nonsenseInputIsRejected() {
        assertThatThrownBy(() -> policy.delayAfter(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BackoffPolicy(Duration.ZERO, Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BackoffPolicy(Duration.ofSeconds(5), Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
