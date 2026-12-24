package com.taskforge.management.dispatch;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("taskforge.scheduler")
record SchedulerSettings(boolean enabled, int intervalMs, int batchSize) {
    SchedulerSettings {
        if (intervalMs < 1 || batchSize < 1) {
            throw new IllegalArgumentException("Scheduler interval and batch size must be positive");
        }
    }
}
