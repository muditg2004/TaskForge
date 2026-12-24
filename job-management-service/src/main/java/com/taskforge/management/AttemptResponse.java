package com.taskforge.management;

import com.taskforge.core.ExecutionAttemptStatus;
import com.taskforge.core.JobExecutionAttempt;

import java.time.Instant;
import java.util.UUID;

public record AttemptResponse(UUID id, UUID jobId, int attemptNumber, String workerId,
                              ExecutionAttemptStatus status, Instant startedAt, Instant finishedAt,
                              String errorMessage, Long durationMs) {
    static AttemptResponse from(JobExecutionAttempt attempt) {
        return new AttemptResponse(attempt.getId(), attempt.getJobId(), attempt.getAttemptNumber(),
                attempt.getWorkerId(), attempt.getStatus(), attempt.getStartedAt(), attempt.getFinishedAt(),
                attempt.getErrorMessage(), attempt.getDurationMs());
    }
}
