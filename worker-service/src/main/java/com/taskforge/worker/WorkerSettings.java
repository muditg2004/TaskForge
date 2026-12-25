package com.taskforge.worker;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("taskforge.worker")
record WorkerSettings(boolean enabled, int concurrency, int prefetch, int leaseMs, int heartbeatMs) {
    WorkerSettings {
        if (concurrency < 1 || concurrency > 64 || prefetch < 1 || prefetch > 100
                || heartbeatMs < 1 || leaseMs < 3L * heartbeatMs) {
            throw new IllegalArgumentException("Require concurrency 1..64, prefetch 1..100 and lease >= 3 positive heartbeat intervals");
        }
    }
}
