package com.taskforge.management.dispatch;

import com.taskforge.core.RetryBackoff;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Component
class LeaseRecovery {
    record Expired(UUID jobId, String workerId, UUID token, long version, int number,
                   int budget, OffsetDateTime expiry) {}
    record Recovered(Expired claim, String status, OffsetDateTime deadline) {}
    private record Timing(OffsetDateTime finished, OffsetDateTime deadline) {}

    private final JdbcTemplate jdbc;
    private final RetryBackoff backoff;
    private final int batchSize;
    private static final Logger log = LoggerFactory.getLogger(LeaseRecovery.class);
    private final TransactionTemplate transaction;
    private record Cursor(OffsetDateTime expiry, UUID id) {}
    private volatile Cursor resumeAfter;

    LeaseRecovery(JdbcTemplate jdbc, PlatformTransactionManager manager,
                  @Value("${taskforge.recovery.batch-size}") int batchSize,
                  @Value("${taskforge.retry.initial-delay-ms}") int initial,
                  @Value("${taskforge.retry.max-delay-ms}") int max) {
        if (batchSize < 1) throw new IllegalArgumentException("Recovery batch must be positive");
        this.batchSize = batchSize;
        this.jdbc = jdbc;
        transaction = new TransactionTemplate(manager);
        transaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.backoff = new RetryBackoff(initial, max);
    }

    public List<Recovered> recover() {
        // Advance past failures and locked rows too. A short page completes the sweep.
        Cursor cursor = resumeAfter;
        var page = jdbc.query("""
                SELECT lease_expires_at, id FROM jobs
                WHERE status='RUNNING' AND lease_expires_at <= statement_timestamp()
                  AND (lease_expires_at,id) > (coalesce(?::timestamptz,'-infinity'),?::uuid)
                ORDER BY lease_expires_at,id LIMIT ?
                """, (rs, row) -> new Cursor(rs.getObject(1, OffsetDateTime.class), rs.getObject(2, UUID.class)),
                cursor == null ? null : cursor.expiry(), cursor == null ? null : cursor.id(), batchSize);
        resumeAfter = page.size() == batchSize ? page.getLast() : null;
        var recovered = new ArrayList<Recovered>();
        for (var candidate : page) {
            try {
                var result = transaction.execute(tx -> recoverOne(candidate.id()));
                if (result != null) recovered.add(result);
            } catch (RuntimeException ex) {
                log.atError().addKeyValue("jobId", candidate.id())
                        .addKeyValue("failure", ex instanceof InconsistentClaim ? ex.getMessage()
                                : ex.getClass().getSimpleName()).log("Lease recovery failed");
            }
        }
        return recovered;
    }

    private static final class InconsistentClaim extends RuntimeException {
        InconsistentClaim(String reason) { super(reason); }
    }

    private Recovered recoverOne(UUID id) {
        var locked = jdbc.query("""
                SELECT id, lease_owner, lease_token, dispatch_version, attempt_count, max_attempts, lease_expires_at
                FROM jobs WHERE id=? AND status='RUNNING' AND lease_expires_at <= statement_timestamp()
                FOR UPDATE SKIP LOCKED
                """, (rs, row) -> new Expired(rs.getObject(1, UUID.class), rs.getString(2),
                rs.getObject(3, UUID.class), rs.getLong(4), rs.getInt(5), rs.getInt(6),
                rs.getObject(7, OffsetDateTime.class)), id);
        if (locked.isEmpty()) return null;
        var claim = locked.getFirst();
        boolean retry = claim.number() < claim.budget();
        String status = retry ? "RETRY_WAIT" : "FAILED";
        long delay = retry ? backoff.delayMs(claim.number()) : 0;
        // Recheck under the job lock before touching its attempt.
        var updates = jdbc.query("""
                UPDATE jobs SET status=?, last_error='Worker lease expired', result=NULL,
                    updated_at=statement_timestamp(),
                    next_run_at=CASE WHEN ? THEN statement_timestamp() + ? * interval '1 millisecond' END,
                    completed_at=CASE WHEN ? THEN NULL ELSE statement_timestamp() END,
                    lease_token=NULL, lease_owner=NULL, lease_expires_at=NULL
                WHERE id=? AND status='RUNNING' AND lease_expires_at <= clock_timestamp()
                  AND lease_token=? AND lease_owner=? AND dispatch_version=? AND attempt_count=?
                RETURNING updated_at, next_run_at
                """, (rs, row) -> new Timing(rs.getObject(1, OffsetDateTime.class),
                rs.getObject(2, OffsetDateTime.class)), status, retry, delay, retry,
                claim.jobId(), claim.token(), claim.workerId(), claim.version(), claim.number());
        if (updates.size() != 1) throw new InconsistentClaim("Expired ownership mismatch");
        var timing = updates.getFirst();
        int count = jdbc.update("""
                UPDATE job_execution_attempts SET status='ABANDONED', error_message='Worker lease expired',
                    finished_at=?, duration_ms=greatest(0,floor(extract(epoch FROM
                        (CAST(? AS timestamptz) - started_at))*1000))::bigint
                WHERE job_id=? AND attempt_number=? AND worker_id=? AND lease_token=? AND status='RUNNING'
                """, timing.finished(), timing.finished(), claim.jobId(), claim.number(),
                claim.workerId(), claim.token());
        if (count != 1) throw new InconsistentClaim("Missing or inconsistent running attempt");
        return new Recovered(claim, status, timing.deadline());
    }
}
