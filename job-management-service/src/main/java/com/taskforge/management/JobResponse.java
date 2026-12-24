package com.taskforge.management;

import com.fasterxml.jackson.databind.JsonNode;
import com.taskforge.core.Job;
import com.taskforge.core.JobStatus;
import com.taskforge.core.JobType;

import java.time.Instant;
import java.util.UUID;

public record JobResponse(UUID id, JobType type, JsonNode payload, JobStatus status,
                          Instant scheduledAt, Instant nextRunAt, int attemptCount, int maxAttempts,
                          JsonNode result, String lastError, Instant createdAt, Instant updatedAt,
                          Instant completedAt) {
    static JobResponse from(Job job) {
        return new JobResponse(job.getId(), job.getJobType(), job.getPayload(), job.getStatus(),
                job.getScheduledAt(), job.getNextRunAt(), job.getAttemptCount(), job.getMaxAttempts(),
                job.getResult(), job.getLastError(), job.getCreatedAt(), job.getUpdatedAt(), job.getCompletedAt());
    }
}
