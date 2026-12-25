package com.taskforge.management;

import com.taskforge.core.Job;
import com.taskforge.core.JobExecutionAttemptRepository;
import com.taskforge.core.JobRepository;
import com.taskforge.core.JobStatus;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

@Service
@Transactional(readOnly = true)
class JobService {
    record Outcome(JobResponse job, boolean created) {}
    static class MissingJob extends RuntimeException {}
    static class KeyConflict extends RuntimeException {}
    static class CancellationConflict extends RuntimeException {}
    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(JobService.class);

    private final JobRepository jobs;
    private final JobExecutionAttemptRepository attempts;
    private final JdbcTemplate jdbc;

    JobService(JobRepository jobs, JobExecutionAttemptRepository attempts, JdbcTemplate jdbc) {
        this.jobs = jobs;
        this.attempts = attempts;
        this.jdbc = jdbc;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Outcome submit(SubmitJobRequest input, String key) {
        if (key != null && (key.isBlank() || key.codePointCount(0, key.length()) > 128)) {
            throw new InvalidRequest("Idempotency-Key must contain 1 to 128 characters and cannot be blank.");
        }
        Submission request = Submission.normalize(input);
        UUID id = UUID.randomUUID();
        var now = Instant.now().atOffset(ZoneOffset.UTC);
        var due = request.scheduledAt() == null ? now : request.scheduledAt().atOffset(ZoneOffset.UTC);
        int inserted = jdbc.update("""
                INSERT INTO jobs (id, job_type, payload, status, idempotency_key, request_hash,
                                  scheduled_at, next_run_at, max_attempts, created_at, updated_at)
                VALUES (?, ?, CAST(? AS jsonb), 'PENDING', ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (idempotency_key) DO NOTHING
                """, id, request.type().name(), request.payload(), key, request.hash(),
                due, due, request.maxAttempts(), now, now);
        if (inserted == 1) return new Outcome(get(id), true);

        // A separate statement gets a fresh snapshot after a conflicting insert commits.
        Job existing = jobs.findByIdempotencyKey(key).orElseThrow();
        if (!existing.getRequestHash().equals(request.hash())) throw new KeyConflict();
        return new Outcome(JobResponse.from(existing), false);
    }

    @Transactional
    public JobResponse cancel(UUID id) {
        var rows = jdbc.queryForList("""
                SELECT status, lease_owner, lease_expires_at, attempt_count, dispatch_version, next_run_at
                FROM jobs WHERE id=? FOR UPDATE
                """, id);
        if (rows.isEmpty()) throw new MissingJob();
        var row = rows.getFirst();
        var status = JobStatus.valueOf((String) row.get("status"));
        if (status == JobStatus.CANCELLED) return get(id);
        var entry = log.atInfo().addKeyValue("jobId", id).addKeyValue("previousStatus", status)
                .addKeyValue("workerId", row.get("lease_owner")).addKeyValue("leaseExpiry", row.get("lease_expires_at"))
                .addKeyValue("attemptNumber", row.get("attempt_count")).addKeyValue("dispatchVersion", row.get("dispatch_version"))
                .addKeyValue("previousNextRunAt", row.get("next_run_at"));
        if (status != JobStatus.PENDING && status != JobStatus.QUEUED && status != JobStatus.RETRY_WAIT) {
            entry.log("Job cancellation conflict");
            throw new CancellationConflict();
        }
        int changed = jdbc.update("""
                UPDATE jobs SET status='CANCELLED', updated_at=statement_timestamp(), completed_at=statement_timestamp(),
                    next_run_at=NULL, result=NULL, last_error=NULL, lease_owner=NULL, lease_token=NULL, lease_expires_at=NULL
                WHERE id=? AND status IN ('PENDING','QUEUED','RETRY_WAIT')
                """, id);
        if (changed != 1) throw new IllegalStateException("Cancellation state changed under lock");
        var job = get(id);
        entry.addKeyValue("status", job.status()).log("Job cancelled");
        return job;
    }

    public JobResponse get(UUID id) {
        return JobResponse.from(jobs.findById(id).orElseThrow(MissingJob::new));
    }

    public JobPage list(JobStatus status, int page, int size) {
        if (page < 0 || size < 1 || size > 100 || (long) page * size > Integer.MAX_VALUE) {
            throw new InvalidRequest("Use a nonnegative page, size 1 to 100 and a 32-bit offset.");
        }
        var request = PageRequest.of(page, size, Sort.by(Sort.Direction.DESC, "createdAt", "id"));
        var result = status == null ? jobs.findAll(request) : jobs.findByStatus(status, request);
        return new JobPage(result.map(JobResponse::from).getContent(), page, size,
                result.getTotalElements(), result.getTotalPages());
    }

    public List<AttemptResponse> attempts(UUID id) {
        if (!jobs.existsById(id)) throw new MissingJob();
        return attempts.findByJobIdOrderByAttemptNumberAsc(id).stream().map(AttemptResponse::from).toList();
    }
}
