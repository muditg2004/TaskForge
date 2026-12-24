package com.taskforge.core;

import com.fasterxml.jackson.databind.JsonNode;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;
import jakarta.persistence.*;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "jobs")
public class Job {
    @Id
    private UUID id;
    @Enumerated(EnumType.STRING)
    private JobType jobType;
    @JdbcTypeCode(SqlTypes.JSON)
    private JsonNode payload;
    @Enumerated(EnumType.STRING)
    private JobStatus status;
    private String idempotencyKey;
    private String requestHash;
    private Instant scheduledAt;
    private Instant nextRunAt;
    private int attemptCount;
    private int maxAttempts;
    private long dispatchVersion;
    private String leaseOwner;
    private UUID leaseToken;
    private Instant leaseExpiresAt;
    @JdbcTypeCode(SqlTypes.JSON)
    private JsonNode result;
    private String lastError;
    private Instant createdAt;
    private Instant updatedAt;
    private Instant completedAt;

    protected Job() {}

    public UUID getId() {
        return id;
    }

    public JobType getJobType() {
        return jobType;
    }

    public JsonNode getPayload() {
        return payload;
    }

    public JobStatus getStatus() {
        return status;
    }

    public String getIdempotencyKey() {
        return idempotencyKey;
    }

    public String getRequestHash() {
        return requestHash;
    }

    public Instant getScheduledAt() {
        return scheduledAt;
    }

    public Instant getNextRunAt() {
        return nextRunAt;
    }

    public int getAttemptCount() {
        return attemptCount;
    }

    public int getMaxAttempts() {
        return maxAttempts;
    }

    public long getDispatchVersion() {
        return dispatchVersion;
    }

    public String getLeaseOwner() {
        return leaseOwner;
    }

    public UUID getLeaseToken() {
        return leaseToken;
    }

    public Instant getLeaseExpiresAt() {
        return leaseExpiresAt;
    }

    public JsonNode getResult() {
        return result;
    }

    public String getLastError() {
        return lastError;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public Instant getCompletedAt() {
        return completedAt;
    }
}
