package com.taskforge.management.dispatch;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.taskforge.core.JobExecutionRequested;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Component
class JobDispatcher {
    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;
    private final SchedulerSettings settings;

    JobDispatcher(JdbcTemplate jdbc, ObjectMapper mapper, SchedulerSettings settings) {
        this.jdbc = jdbc;
        this.mapper = mapper;
        this.settings = settings;
    }

    @Transactional
    public List<JobExecutionRequested> dispatch() {
        var events = jdbc.query("""
                WITH due AS (
                    SELECT id FROM jobs
                    WHERE status IN ('PENDING', 'RETRY_WAIT')
                      AND next_run_at IS NOT NULL AND next_run_at <= now()
                      AND attempt_count < max_attempts
                    ORDER BY next_run_at, id LIMIT ? FOR UPDATE SKIP LOCKED
                )
                UPDATE jobs j SET status = 'QUEUED', dispatch_version = j.dispatch_version + 1,
                                  next_run_at = NULL, updated_at = now()
                FROM due WHERE j.id = due.id
                RETURNING j.id, j.dispatch_version, j.updated_at
                """, (rs, row) -> JobExecutionRequested.create(rs.getObject(1, UUID.class),
                rs.getLong(2), rs.getTimestamp(3).toInstant()), settings.batchSize());
        if (!events.isEmpty()) {
            jdbc.batchUpdate("""
                    INSERT INTO outbox_events (id, job_id, dispatch_version, event_type, payload,
                                               status, next_publish_at, created_at)
                    VALUES (?, ?, ?, ?, CAST(? AS jsonb), 'PENDING', now(), now())
                    """, events, settings.batchSize(), (statement, event) -> {
                statement.setObject(1, event.eventId());
                statement.setObject(2, event.jobId());
                statement.setLong(3, event.dispatchVersion());
                statement.setString(4, event.eventType());
                try {
                    statement.setString(5, mapper.writeValueAsString(event));
                } catch (JsonProcessingException ex) {
                    throw new IllegalStateException("Cannot encode dispatch event", ex);
                }
            });
        }
        return events;
    }
}
