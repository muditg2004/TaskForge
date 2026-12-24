package com.taskforge.management.dispatch;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("taskforge.outbox")
record OutboxSettings(boolean enabled, int intervalMs, int maxEvents, int claimMs,
                      int confirmTimeoutMs, int initialRetryMs, int maxRetryMs) {
    OutboxSettings {
        if (intervalMs < 1 || maxEvents < 1 || confirmTimeoutMs < 1 || claimMs <= confirmTimeoutMs
                || initialRetryMs < 1 || maxRetryMs < initialRetryMs) {
            throw new IllegalArgumentException("Use positive outbox settings, claim longer than confirm timeout "
                    + "and maximum retry delay at least as large as initial delay");
        }
    }

    long retryDelayMs(int attempt) {
        long delay = initialRetryMs;
        for (int i = 1; i < attempt && delay < maxRetryMs; i++) {
            delay = Math.min(delay * 2, maxRetryMs);
        }
        return delay;
    }
}
