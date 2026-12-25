# PostgreSQL schema

[Flyway V1](../database/migration/V1__create_taskforge_schema.sql) defines three business tables. Management applies migrations before Hibernate validates the schema. Both applications use UUID primary keys, string enums, JSONB and timestamptz mapped to Java Instant. All columns are required except those explicitly listed as nullable below.

## jobs

job_type selects DEMO_TASK, REPORT_GENERATION or DATA_VALIDATION. payload is a JSON object. A nullable unique idempotency_key accepts up to 128 characters. The request_hash is a 64-character lowercase SHA-256 hex digest even without a key. scheduled_at, created_at and updated_at are populated on insert. next_run_at is initially scheduled_at and can later be null.

attempt_count starts at zero and cannot exceed max_attempts (default 3, range 1–10). dispatch_version starts at zero. Both counters are nonnegative. lease_owner, lease_token, lease_expires_at, result, last_error and completed_at are nullable.

| Status | Meaning |
| --- | --- |
| PENDING | Accepted and waiting for dispatch. |
| QUEUED | Durable dispatch intent committed. Broker publication can still be pending. |
| RUNNING | Claimed by a worker. |
| RETRY_WAIT | Failed or abandoned attempt committed. The same job awaits next_run_at with remaining budget. |
| SUCCEEDED | Completed successfully. |
| FAILED | Terminal failure. |
| CANCELLED | Terminal cancellation of waiting work. Previous attempts and dispatch events remain intact. |

Indexes cover (status, next_run_at), (status, lease_expires_at) and (created_at, id). PostgreSQL can scan the last index backward for newest-first pagination.

### Worker leases and cancellation

The V1 jobs_lease_idx on (status, lease_expires_at) supports scanning expired RUNNING claims. A renewal locks the job and checks PostgreSQL time, worker identity, lease token, dispatch version and attempt number. Only a live matching claim can extend expiry. Worker lease tokens are separate from publisher claim tokens.

Management locks expired jobs using SKIP LOCKED, revalidates each expiry, clears lease fields and closes the matching RUNNING attempt as ABANDONED. The attempt keeps its original token and worker ID. Duration runs through the database recovery timestamp. The retry or terminal decision uses the current attempt count. Neither attempt_count nor dispatch_version changes during recovery. Missing or mismatched attempt rows roll back the transaction.

Cancellation locks the job, accepts only waiting states and clears scheduling, error, result and ownership fields. CANCELLED is terminal and repeated cancellation does not rewrite the row. No V1 change was required.

### Execution retry transaction

A retryable failure with attempt_count below max_attempts stores next_run_at = PostgreSQL statement time + capped exponential delay. The transaction updates last_error, clears result, completed_at and lease fields, and closes the matching attempt as FAILED with the same finish time used to compute the deadline. Exhaustion and non-retryable failures instead set FAILED and completed_at with a null deadline. Success sets SUCCEEDED and clears last_error and next_run_at. Only a claim increments attempt_count.

Each retry reuses jobs.id. Dispatch increments dispatch_version and writes a new outbox UUID. The unique (job_id, dispatch_version) constraint protects dispatch intent. Conditional claims and the unique (job_id, attempt_number) constraint protect history. Publication retries only change outbox state. No migration is required.

## job_execution_attempts

job_id references jobs. Each positive attempt_number is unique per job. worker_id, lease_token and started_at identify the claim. Status accepts RUNNING, SUCCEEDED, FAILED, TIMED_OUT or ABANDONED. finished_at, error_message and nonnegative duration_ms are nullable. The unique index also supports ordered history.

## outbox_events

job_id references jobs. Each nonnegative dispatch_version is unique per job. event_type, object payload, created_at and next_publish_at describe delivery. Status accepts PENDING, PUBLISHING or PUBLISHED. publish_attempts starts at zero and cannot be negative. claim_token, claim_expires_at, published_at and last_error are nullable. Indexes cover (status, next_publish_at) and (status, claim_expires_at).

The scheduler increments jobs.dispatch_version, clears next_run_at and inserts the matching PENDING outbox event atomically. The relay increments publish_attempts when claiming, including expired PUBLISHING claims. It conditionally records PUBLISHED or resets to PENDING with a new next_publish_at. Both writes check the token and expiry. The immutable payload is described in the [message contract](message-contract.md). The worker increments attempt_count and inserts a RUNNING attempt in one transaction. The attempt keeps its worker ID and lease token for history. Completion clears job ownership, records the terminal result or error and finishes the same attempt with a nonnegative duration in milliseconds. V1 is unchanged.
