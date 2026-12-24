package com.taskforge.management.dispatch;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

@Component
class OutboxStore {
    record Claim(UUID eventId, UUID jobId, long dispatchVersion, UUID token, int attempt, String body) {}

    private static final String OWNED = """
             WHERE id = ? AND status = 'PUBLISHING' AND claim_token = ?
               AND claim_expires_at > clock_timestamp()
            """;
    private final JdbcTemplate jdbc;
    private final OutboxSettings settings;

    OutboxStore(JdbcTemplate jdbc, OutboxSettings settings) {
        this.jdbc = jdbc;
        this.settings = settings;
    }

    @Transactional
    public Optional<Claim> claim() {
        return jdbc.query("""
                WITH candidate AS (
                    SELECT id FROM outbox_events
                    WHERE (status = 'PENDING' AND next_publish_at <= now())
                       OR (status = 'PUBLISHING' AND claim_expires_at <= now())
                    ORDER BY CASE WHEN status = 'PENDING' THEN next_publish_at ELSE claim_expires_at END, id
                    LIMIT 1 FOR UPDATE SKIP LOCKED
                )
                UPDATE outbox_events e SET status = 'PUBLISHING', claim_token = gen_random_uuid(),
                    claim_expires_at = clock_timestamp() + ? * interval '1 millisecond',
                    publish_attempts = publish_attempts + 1
                FROM candidate WHERE e.id = candidate.id
                RETURNING e.id, job_id, dispatch_version, claim_token, publish_attempts, payload::text
                """, (rs, row) -> new Claim(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class),
                rs.getLong(3), rs.getObject(4, UUID.class), rs.getInt(5), rs.getString(6)),
                settings.claimMs()).stream().findFirst();
    }

    @Transactional
    public boolean complete(Claim claim) {
        return jdbc.update("""
                UPDATE outbox_events SET status = 'PUBLISHED', published_at = clock_timestamp(),
                    claim_token = NULL, claim_expires_at = NULL, last_error = NULL
                """ + OWNED, claim.eventId(), claim.token()) == 1;
    }

    @Transactional
    public boolean retry(Claim claim, String failure) {
        return jdbc.update("""
                UPDATE outbox_events SET status = 'PENDING', claim_token = NULL, claim_expires_at = NULL,
                    last_error = ?, next_publish_at = clock_timestamp() + ? * interval '1 millisecond'
                """ + OWNED, failure, settings.retryDelayMs(claim.attempt()), claim.eventId(), claim.token()) == 1;
    }
}
