package com.taskforge.management.dispatch;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

class OutboxSettingsTest {
    @Test
    void backoffSaturatesWithoutOverflow() {
        var settings = new OutboxSettings(true, 1000, 10, 30000, 5000, 1000, 60000);
        assertThat(java.util.stream.IntStream.rangeClosed(1, 8).mapToLong(settings::retryDelayMs).toArray())
                .containsExactly(1000, 2000, 4000, 8000, 16000, 32000, 60000, 60000);
        assertThat(settings.retryDelayMs(Integer.MAX_VALUE)).isEqualTo(60000);
        assertThat(new OutboxSettings(true, 1, 1, 2, 1, 1500000000, Integer.MAX_VALUE)
                .retryDelayMs(2)).isEqualTo(Integer.MAX_VALUE);
    }

    @Test
    void rejectsInvalidSettings() {
        assertThatIllegalArgumentException().isThrownBy(() -> new SchedulerSettings(true, 1000, 0));
        assertThatIllegalArgumentException().isThrownBy(() -> new OutboxSettings(true, 1, 1, 5, 5, 1, 60));
        assertThatIllegalArgumentException().isThrownBy(() -> new OutboxSettings(true, 1, 1, 10, 5, 2, 1));
    }
}
