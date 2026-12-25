package com.taskforge.core;

/** Pure execution backoff shared by normal failure handling and lease recovery. */
public record RetryBackoff(int initialDelayMs, int maxDelayMs) {
    public RetryBackoff {
        if (initialDelayMs < 1 || maxDelayMs < initialDelayMs) {
            throw new IllegalArgumentException("Require 0 < initial retry delay <= maximum retry delay");
        }
    }

    public long delayMs(int attemptNumber) {
        if (attemptNumber < 1) throw new IllegalArgumentException("Attempt numbers start at one");
        long delay = initialDelayMs;
        for (int i = 1; i < attemptNumber && delay < maxDelayMs; i++) {
            delay = Math.min(maxDelayMs, delay * 2);
        }
        return delay;
    }
}
