package com.taskforge.worker;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.taskforge.core.JobExecutionRequested;
import com.taskforge.core.JobType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;

@Component
class ExecutionStore {
    record Claim(JobExecutionRequested event, JobType type, JsonNode payload, int number, UUID token) {}
    record Completion(String status, long durationMs) {}

    private final JdbcTemplate jdbc;
    private final WorkerIdentity worker;
    private final WorkerSettings settings;
    private final ObjectReader payloadReader;
    private final ObjectMapper mapper;

    ExecutionStore(JdbcTemplate jdbc, WorkerIdentity worker, WorkerSettings settings, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.worker = worker;
        this.settings = settings;
        this.mapper = mapper;
        this.payloadReader = mapper.reader().with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    }

    @Transactional
    public Optional<Claim> claim(JobExecutionRequested event) {
        // A consumer can receive the message before the relay records its publisher confirm.
        boolean verified = Boolean.TRUE.equals(jdbc.queryForObject("""
                SELECT EXISTS (
                    SELECT 1 FROM outbox_events e JOIN jobs j ON j.id = e.job_id
                    WHERE e.id = ? AND e.job_id = ? AND e.dispatch_version = ? AND e.event_type = ?
                      AND e.payload = CAST(? AS jsonb) AND j.dispatch_version >= e.dispatch_version
                )
                """, Boolean.class, event.eventId(), event.jobId(), event.dispatchVersion(),
                event.eventType(), encode(event)));
        if (!verified) throw new DispatchMessage.Invalid();

        var claimed = jdbc.query("""
                UPDATE jobs SET status = 'RUNNING', attempt_count = attempt_count + 1,
                    lease_owner = ?, lease_token = gen_random_uuid(),
                    lease_expires_at = clock_timestamp() + ? * interval '1 millisecond',
                    updated_at = clock_timestamp()
                WHERE id = ? AND status = 'QUEUED' AND dispatch_version = ? AND attempt_count < max_attempts
                RETURNING job_type, payload::text, attempt_count, lease_token
                """, (rs, row) -> new Claim(event, JobType.valueOf(rs.getString(1)),
                payload(rs.getString(2)), rs.getInt(3), rs.getObject(4, UUID.class)),
                worker.id(), settings.leaseMs(), event.jobId(), event.dispatchVersion()).stream().findFirst();

        claimed.ifPresent(claim -> {
            int inserted = jdbc.update("""
                    INSERT INTO job_execution_attempts (id, job_id, attempt_number, worker_id,
                                                        lease_token, status, started_at)
                    VALUES (gen_random_uuid(), ?, ?, ?, ?, 'RUNNING', clock_timestamp())
                    """, event.jobId(), claim.number(), worker.id(), claim.token());
            if (inserted != 1) throw new IllegalStateException("Missing attempt");
        });
        return claimed;
    }

    @Transactional
    public Optional<Completion> finish(Claim claim, JsonNode result, String error) {
        String status = error == null ? "SUCCEEDED" : "FAILED";
        var timestamps = jdbc.query("""
                UPDATE jobs SET status = ?, result = CAST(? AS jsonb), last_error = ?,
                    completed_at = statement_timestamp(), updated_at = statement_timestamp(),
                    lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL
                WHERE id = ? AND status = 'RUNNING' AND dispatch_version = ? AND attempt_count = ?
                  AND lease_token = ? AND lease_owner = ? AND lease_expires_at > clock_timestamp()
                RETURNING completed_at
                """, (rs, row) -> rs.getObject(1, OffsetDateTime.class), status,
                result == null ? null : encode(result), error, claim.event().jobId(),
                claim.event().dispatchVersion(), claim.number(), claim.token(), worker.id());
        if (timestamps.isEmpty()) return Optional.empty();
        var finished = timestamps.getFirst();
        var durations = jdbc.query("""
                UPDATE job_execution_attempts SET status = ?, finished_at = ?, error_message = ?,
                    duration_ms = GREATEST(0, floor(extract(epoch FROM (CAST(? AS timestamptz) - started_at)) * 1000))::bigint
                WHERE job_id = ? AND attempt_number = ? AND status = 'RUNNING' AND lease_token = ? AND worker_id = ?
                RETURNING duration_ms
                """, (rs, row) -> rs.getLong(1), status, finished, error, finished,
                claim.event().jobId(), claim.number(), claim.token(), worker.id());
        if (durations.size() != 1) throw new IllegalStateException("Attempt does not match active claim");
        return Optional.of(new Completion(status, durations.getFirst()));
    }

    private JsonNode payload(String json) {
        try {
            return payloadReader.readTree(json);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Unreadable persisted payload", ex);
        }
    }

    private String encode(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Cannot encode execution data", ex);
        }
    }
}
