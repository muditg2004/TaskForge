package com.taskforge.worker;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("taskforge.retry")
record RetryPolicy(int initialDelayMs, int maxDelayMs) {
    RetryPolicy {
        new com.taskforge.core.RetryBackoff(initialDelayMs, maxDelayMs);
    }

    long delayMs(int attemptNumber) {
        return new com.taskforge.core.RetryBackoff(initialDelayMs, maxDelayMs).delayMs(attemptNumber);
    }

    long delayFor(ExecutionOutcome outcome, int attemptNumber, int maxAttempts) {
        return outcome.classification() == ExecutionOutcome.Classification.RETRYABLE && attemptNumber < maxAttempts
                ? delayMs(attemptNumber) : 0;
    }
}
