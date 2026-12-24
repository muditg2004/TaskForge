package com.taskforge.core;

import java.time.Instant;
import java.util.UUID;

public record JobExecutionRequested(int schemaVersion, UUID eventId, String eventType,
                                    UUID jobId, long dispatchVersion, Instant occurredAt) {
    public static JobExecutionRequested create(UUID jobId, long version, Instant occurredAt) {
        return new JobExecutionRequested(1, UUID.randomUUID(), "JOB_EXECUTION_REQUESTED",
                jobId, version, occurredAt);
    }
}
