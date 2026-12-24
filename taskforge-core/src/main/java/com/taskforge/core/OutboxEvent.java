package com.taskforge.core;

import com.fasterxml.jackson.databind.JsonNode;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;
import jakarta.persistence.*;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "outbox_events")
public class OutboxEvent {
    @Id
    private UUID id;
    private UUID jobId;
    private long dispatchVersion;
    private String eventType;
    @JdbcTypeCode(SqlTypes.JSON)
    private JsonNode payload;
    @Enumerated(EnumType.STRING)
    private OutboxStatus status;
    private int publishAttempts;
    private Instant nextPublishAt;
    private UUID claimToken;
    private Instant claimExpiresAt;
    private Instant createdAt;
    private Instant publishedAt;
    private String lastError;

    protected OutboxEvent() {}

    public UUID getId() {
        return id;
    }

    public UUID getJobId() {
        return jobId;
    }

    public long getDispatchVersion() {
        return dispatchVersion;
    }

    public String getEventType() {
        return eventType;
    }

    public JsonNode getPayload() {
        return payload;
    }

    public OutboxStatus getStatus() {
        return status;
    }

    public int getPublishAttempts() {
        return publishAttempts;
    }

    public Instant getNextPublishAt() {
        return nextPublishAt;
    }

    public UUID getClaimToken() {
        return claimToken;
    }

    public Instant getClaimExpiresAt() {
        return claimExpiresAt;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getPublishedAt() {
        return publishedAt;
    }

    public String getLastError() {
        return lastError;
    }
}
