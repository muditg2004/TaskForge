package com.taskforge.worker;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("taskforge.worker")
record WorkerSettings(boolean enabled, int concurrency, int prefetch, int leaseMs) {
    WorkerSettings {
        if (concurrency < 1 || concurrency > 64 || prefetch < 1 || prefetch > 100 || leaseMs < 25000) {
            throw new IllegalArgumentException("Require concurrency 1..64, prefetch 1..100 and lease >= 25000 ms");
        }
    }
}
