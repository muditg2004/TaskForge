package com.taskforge.core;

import java.time.Instant;
import java.util.UUID;

public record JobExecutionRequested(int schemaVersion, UUID eventId, String eventType,
                                    UUID jobId, long dispatchVersion, Instant occurredAt) {
    public static final String QUEUE = "taskforge.jobs.execute.queue";
    public static final String EVENT_TYPE = "JOB_EXECUTION_REQUESTED";
    public static final int SCHEMA_VERSION = 1;

    public static JobExecutionRequested create(UUID jobId, long version, Instant occurredAt) {
        return new JobExecutionRequested(SCHEMA_VERSION, UUID.randomUUID(), EVENT_TYPE,
                jobId, version, occurredAt);
    }
}
