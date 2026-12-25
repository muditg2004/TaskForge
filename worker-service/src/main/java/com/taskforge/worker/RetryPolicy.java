package com.taskforge.worker;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("taskforge.retry")
record RetryPolicy(int initialDelayMs, int maxDelayMs) {
    RetryPolicy {
        if (initialDelayMs < 1 || maxDelayMs < initialDelayMs) {
            throw new IllegalArgumentException("Require 0 < initial retry delay <= maximum retry delay");
        }
    }

    long delayMs(int attemptNumber) {
        if (attemptNumber < 1) throw new IllegalArgumentException("Attempt numbers start at one");
        // Double an int-sized value in a long and stop as soon as the cap is reached.
        long delay = initialDelayMs;
        for (int i = 1; i < attemptNumber && delay < maxDelayMs; i++) {
            delay = Math.min(maxDelayMs, delay * 2);
        }
        return delay;
    }

    long delayFor(ExecutionOutcome outcome, int attemptNumber, int maxAttempts) {
        return outcome.classification() == ExecutionOutcome.Classification.RETRYABLE && attemptNumber < maxAttempts
                ? delayMs(attemptNumber) : 0;
    }
}
