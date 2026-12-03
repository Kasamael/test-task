package com.payments.common.money;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import org.junit.jupiter.api.Test;

class MoneyTest {

    @Test
    void sameAmountWithDifferentScaleIsEqualAfterNormalization() {
        assertThat(Money.normalize(new BigDecimal("1000")))
                .isEqualTo(Money.normalize(new BigDecimal("1000.00")))
                .isEqualTo(Money.normalize(new BigDecimal("1000.0")))
                .isEqualTo(new BigDecimal("1000.00"));
        // Plain BigDecimal.equals would say otherwise: this is the trap normalization removes.
        assertThat(new BigDecimal("1000")).isNotEqualTo(new BigDecimal("1000.00"));
    }

    @Test
    void moreThanTwoDecimalsIsRejectedNotRounded() {
        assertThatThrownBy(() -> Money.normalize(new BigDecimal("10.001")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("10.001");
    }

    @Test
    void trailingZerosBeyondTwoDecimalsAreFine() {
        assertThat(Money.normalize(new BigDecimal("10.500"))).isEqualTo(new BigDecimal("10.50"));
    }

    @Test
    void nullIsRejected() {
        assertThatThrownBy(() -> Money.normalize(null)).isInstanceOf(IllegalArgumentException.class);
    }
}
