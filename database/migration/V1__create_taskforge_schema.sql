CREATE TABLE jobs (
    id uuid PRIMARY KEY,
    job_type varchar NOT NULL CHECK (job_type IN ('DEMO_TASK', 'REPORT_GENERATION', 'DATA_VALIDATION')),
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    status varchar NOT NULL CHECK (status IN ('PENDING', 'QUEUED', 'RUNNING', 'RETRY_WAIT', 'SUCCEEDED', 'FAILED', 'CANCELLED')),
    idempotency_key varchar(128) UNIQUE CHECK (btrim(idempotency_key) <> ''),
    request_hash varchar(64) NOT NULL CHECK (request_hash ~ '^[0-9a-f]{64}$'),
    scheduled_at timestamptz NOT NULL,
    next_run_at timestamptz,
    attempt_count integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts integer NOT NULL DEFAULT 3 CHECK (max_attempts BETWEEN 1 AND 10),
    dispatch_version bigint NOT NULL DEFAULT 0 CHECK (dispatch_version >= 0),
    lease_owner varchar,
    lease_token uuid,
    lease_expires_at timestamptz,
    result jsonb,
    last_error text,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    completed_at timestamptz,
    CHECK (attempt_count <= max_attempts)
);

CREATE TABLE job_execution_attempts (
    id uuid PRIMARY KEY,
    job_id uuid NOT NULL REFERENCES jobs(id),
    attempt_number integer NOT NULL CHECK (attempt_number > 0),
    worker_id varchar NOT NULL,
    lease_token uuid NOT NULL,
    status varchar NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'TIMED_OUT', 'ABANDONED')),
    started_at timestamptz NOT NULL,
    finished_at timestamptz,
    error_message text,
    duration_ms bigint CHECK (duration_ms >= 0),
    UNIQUE (job_id, attempt_number)
);

CREATE TABLE outbox_events (
    id uuid PRIMARY KEY,
    job_id uuid NOT NULL REFERENCES jobs(id),
    dispatch_version bigint NOT NULL DEFAULT 0 CHECK (dispatch_version >= 0),
    event_type varchar NOT NULL,
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    status varchar NOT NULL CHECK (status IN ('PENDING', 'PUBLISHING', 'PUBLISHED')),
    publish_attempts integer NOT NULL DEFAULT 0 CHECK (publish_attempts >= 0),
    next_publish_at timestamptz NOT NULL,
    claim_token uuid,
    claim_expires_at timestamptz,
    created_at timestamptz NOT NULL,
    published_at timestamptz,
    last_error text,
    UNIQUE (job_id, dispatch_version)
);

CREATE INDEX jobs_due_idx ON jobs(status, next_run_at);
CREATE INDEX jobs_lease_idx ON jobs(status, lease_expires_at);
CREATE INDEX jobs_created_idx ON jobs(created_at, id);
CREATE INDEX outbox_due_idx ON outbox_events(status, next_publish_at);
CREATE INDEX outbox_claim_idx ON outbox_events(status, claim_expires_at);
