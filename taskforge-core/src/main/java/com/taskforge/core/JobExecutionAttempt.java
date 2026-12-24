package com.taskforge.core;

import jakarta.persistence.*;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "job_execution_attempts")
public class JobExecutionAttempt {
    @Id
    private UUID id;
    private UUID jobId;
    private int attemptNumber;
    private String workerId;
    private UUID leaseToken;
    @Enumerated(EnumType.STRING)
    private ExecutionAttemptStatus status;
    private Instant startedAt;
    private Instant finishedAt;
    private String errorMessage;
    private Long durationMs;

    protected JobExecutionAttempt() {}

    public UUID getId() {
        return id;
    }

    public UUID getJobId() {
        return jobId;
    }

    public int getAttemptNumber() {
        return attemptNumber;
    }

    public String getWorkerId() {
        return workerId;
    }

    public UUID getLeaseToken() {
        return leaseToken;
    }

    public ExecutionAttemptStatus getStatus() {
        return status;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getFinishedAt() {
        return finishedAt;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public Long getDurationMs() {
        return durationMs;
    }
}
