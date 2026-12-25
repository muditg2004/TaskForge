BEGIN READ ONLY;
-- Expect no rows. Compare current state with all retained attempts and dispatches.
SELECT j.id, j.status, j.attempt_count, a.total, a.active, j.dispatch_version, e.events
FROM jobs j
CROSS JOIN LATERAL (
    SELECT count(*) total, count(DISTINCT attempt_number) numbers, max(attempt_number) last_number,
           count(*) FILTER (WHERE status='RUNNING') active,
           count(*) FILTER (WHERE status='RUNNING' AND attempt_number=j.attempt_count
               AND lease_token=j.lease_token AND worker_id=j.lease_owner) owned,
           bool_or((status='RUNNING') <> (finished_at IS NULL)
               OR (attempt_number < j.attempt_count AND status NOT IN ('FAILED','ABANDONED','TIMED_OUT'))
               OR (status='SUCCEEDED') <> (j.status='SUCCEEDED' AND attempt_number=j.attempt_count)
               OR (j.status='CANCELLED' AND started_at > j.completed_at)) invalid
    FROM job_execution_attempts WHERE job_id=j.id
) a
CROSS JOIN LATERAL (
    SELECT count(*) events, count(DISTINCT dispatch_version) versions,
           min(dispatch_version) first_version, max(dispatch_version) last_version
    FROM outbox_events WHERE job_id=j.id
) e
WHERE j.attempt_count > j.max_attempts OR j.attempt_count <> a.total
   OR a.numbers <> a.total OR a.last_number <> a.total OR a.invalid
   OR a.active <> (j.status='RUNNING')::int OR a.owned <> a.active
   OR num_nonnulls(j.lease_owner,j.lease_token,j.lease_expires_at) <> CASE WHEN j.status='RUNNING' THEN 3 ELSE 0 END
   OR (j.status IN ('SUCCEEDED','FAILED','CANCELLED')) <> (j.completed_at IS NOT NULL)
   OR (j.status IN ('PENDING','RETRY_WAIT')) <> (j.next_run_at IS NOT NULL)
   OR (j.status='RETRY_WAIT' AND (j.next_run_at <= j.updated_at OR j.attempt_count >= j.max_attempts))
   OR (j.status IN ('SUCCEEDED','FAILED','RETRY_WAIT') AND a.total=0)
   OR e.events <> j.dispatch_version OR e.versions <> e.events
   OR e.first_version <> 1 OR e.last_version <> j.dispatch_version;
COMMIT;
