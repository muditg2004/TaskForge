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
    record Claim(JobExecutionRequested event, JobType type, JsonNode payload, int number, int maxAttempts, UUID token) {}
    record Completion(String status, long durationMs, long retryDelayMs, OffsetDateTime nextRunAt) {}
    private record Timing(OffsetDateTime finishedAt, OffsetDateTime nextRunAt) {}

    private final RetryPolicy retryPolicy;

    private final JdbcTemplate jdbc;
    private final WorkerIdentity worker;
    private final WorkerSettings settings;
    private final ObjectReader payloadReader;
    private final ObjectMapper mapper;

    ExecutionStore(JdbcTemplate jdbc, WorkerIdentity worker, WorkerSettings settings, ObjectMapper mapper,
                   RetryPolicy retryPolicy) {
        this.retryPolicy = retryPolicy;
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
                RETURNING job_type, payload::text, attempt_count, max_attempts, lease_token
                """, (rs, row) -> new Claim(event, JobType.valueOf(rs.getString(1)),
                payload(rs.getString(2)), rs.getInt(3), rs.getInt(4), rs.getObject(5, UUID.class)),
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

    // Acquire the lock in a separate statement. A pre-lock WHERE expression
    // may otherwise have been evaluated before waiting on another transaction.
    private void lockJob(Claim claim) {
        jdbc.query("SELECT id FROM jobs WHERE id = ? FOR UPDATE",
                (rs, row) -> rs.getObject(1, UUID.class), claim.event().jobId());
    }

    @Transactional
    public Optional<OffsetDateTime> renew(Claim claim) {
        lockJob(claim);
        return jdbc.query("""
                UPDATE jobs SET lease_expires_at = clock_timestamp() + ? * interval '1 millisecond'
                WHERE id = ? AND status = 'RUNNING' AND dispatch_version = ? AND attempt_count = ?
                  AND lease_token = ? AND lease_owner = ? AND lease_expires_at > clock_timestamp()
                RETURNING lease_expires_at
                """, (rs, row) -> rs.getObject(1, OffsetDateTime.class), settings.leaseMs(),
                claim.event().jobId(), claim.event().dispatchVersion(), claim.number(), claim.token(), worker.id())
                .stream().findFirst();
    }

    @Transactional
    public Optional<Completion> finish(Claim claim, ExecutionOutcome outcome) {
        lockJob(claim);
        long delay = retryPolicy.delayFor(outcome, claim.number(), claim.maxAttempts());
        boolean retry = delay > 0;
        String attemptStatus = outcome.classification() == ExecutionOutcome.Classification.SUCCESS
                ? "SUCCEEDED" : "FAILED";
        String jobStatus = retry ? "RETRY_WAIT" : attemptStatus;
        var timestamps = jdbc.query("""
                UPDATE jobs SET status = ?, result = CAST(? AS jsonb), last_error = ?,
                    next_run_at = CASE WHEN ? THEN statement_timestamp() + ? * interval '1 millisecond' END,
                    completed_at = CASE WHEN ? THEN NULL ELSE statement_timestamp() END,
                    updated_at = statement_timestamp(),
                    lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL
                WHERE id = ? AND status = 'RUNNING' AND dispatch_version = ? AND attempt_count = ?
                  AND lease_token = ? AND lease_owner = ? AND lease_expires_at > clock_timestamp()
                  AND max_attempts = ?
                RETURNING updated_at, next_run_at
                """, (rs, row) -> new Timing(rs.getObject(1, OffsetDateTime.class), rs.getObject(2, OffsetDateTime.class)),
                jobStatus, outcome.result() == null ? null : encode(outcome.result()), outcome.error(),
                retry, delay, retry, claim.event().jobId(), claim.event().dispatchVersion(), claim.number(),
                claim.token(), worker.id(), claim.maxAttempts());
        if (timestamps.isEmpty()) return Optional.empty();
        var timing = timestamps.getFirst();
        var finished = timing.finishedAt();
        var durations = jdbc.query("""
                UPDATE job_execution_attempts SET status = ?, finished_at = ?, error_message = ?,
                    duration_ms = GREATEST(0, floor(extract(epoch FROM (CAST(? AS timestamptz) - started_at)) * 1000))::bigint
                WHERE job_id = ? AND attempt_number = ? AND status = 'RUNNING' AND lease_token = ? AND worker_id = ?
                RETURNING duration_ms
                """, (rs, row) -> rs.getLong(1), attemptStatus, finished, outcome.error(), finished,
                claim.event().jobId(), claim.number(), claim.token(), worker.id());
        if (durations.size() != 1) throw new IllegalStateException("Attempt does not match active claim");
        return Optional.of(new Completion(jobStatus, durations.getFirst(), delay, timing.nextRunAt()));
    }

    private JsonNode payload(String json) {
        try {
            return payloadReader.readTree(json);
        } catch (JsonProcessingException ex) {
            // Record malformed stored JSON as a terminal input failure after the claim commits.
            return com.fasterxml.jackson.databind.node.MissingNode.getInstance();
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
