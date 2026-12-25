# Architecture

## System boundaries

```mermaid
flowchart LR
    C[REST client] -->|HTTP| M
    subgraph Management service
        M[Jobs API]
        S[Scheduler]
        O[Outbox relay]
        R[Lease recovery]
    end
    M <-->|submit, read, cancel| P[(PostgreSQL)]
    S -->|queue job and insert event| P
    P <-->|claim and finalize event| O
    R -->|abandon expired attempts| P
    O -->|persistent dispatch| Q[RabbitMQ execution queue]
    Q --> W1[Worker 1]
    Q --> W2[Worker 2]
    W1 <-->|claim, renew, finish| P
    W2 <-->|claim, renew, finish| P
    Q -->|rejected messages| D[Dead-letter queue]
```

Each management component runs in the same application. PostgreSQL answers “what is due, who owns it and what finished?” RabbitMQ answers “which available consumer receives this dispatch?” Job input and results stay in PostgreSQL.

## Foundation

Management and worker processes each use Spring MVC to serve Actuator. Only management exposes OpenAPI and runs Flyway. Both use a plain core JAR and have independent connection pools to the same PostgreSQL database and RabbitMQ broker. Neither executable depends on the other. Both explicitly scan core for shared JPA entities and repositories and validate the [schema](database-schema.md). Worker tests load V1 directly into disposable PostgreSQL before startup. Each worker resolves its identity once for logs and application use.

## Submission and reads

Management validates the [request](api-contract.md), materializes defaults and hashes canonical JSON. A READ COMMITTED transaction uses JDBC to insert a PENDING job with ON CONFLICT (idempotency_key) DO NOTHING. The unique index arbitrates concurrent submissions. PostgreSQL waits for an in-flight winner. After a conflict, a separate JPA query receives a fresh statement snapshot and compares the committed hash. Equivalent submissions replay the job and conflicting inputs return 409. Null keys remain independent. JDBC and JPA participate in the same transaction.

Job reads use dedicated response records. Listing uses stable descending creation time and UUID order. No submission writes attempts or outbox rows, sends AMQP messages or runs handlers.

Compose waits for both infrastructure services and then for management health before starting workers. Outside Compose, start management first. Health includes database and broker probes. A broker outage can therefore mark both services unhealthy even when database access still works.

Shared storage makes conditional updates and transaction boundaries straightforward. It couples deployments to schema compatibility and puts pressure on database connections as worker counts grow. Use backward-compatible migrations as the schema evolves.

Spring Data JPA handles entity mapping, paging and ordered history reads. JdbcTemplate exposes the PostgreSQL-specific conflict handling, row locks, conditional updates and RETURNING clauses needed to decide ownership without a separate read-modify-write cycle.

## Scheduling and publication

Sending before a database commit could expose a dispatch that later rolls back. Sending after commit without an outbox could strand a queued job if the process crashes. JobDispatcher instead commits both writes together. FOR UPDATE SKIP LOCKED lets another poll take different rows without waiting. This sacrifices strict FIFO ordering.

## Successful execution

```mermaid
sequenceDiagram
    participant C as Client
    participant M as Management
    participant P as PostgreSQL
    participant B as RabbitMQ
    participant W as Worker
    C->>M: POST /api/v1/jobs
    M->>P: Commit PENDING
    M-->>C: 201 and job ID
    M->>P: Commit QUEUED and pending event v1
    M->>P: Claim event and commit PUBLISHING
    M->>B: Mandatory persistent publish
    B-->>M: Positive confirm without return
    M->>P: Finalize PUBLISHED with claim token
    B->>W: Deliver v1
    W->>P: Verify event, claim job and insert attempt atomically
    W->>W: Execute registered handler outside transaction
    W->>P: Commit SUCCEEDED on job and attempt
    W->>B: Manual ACK
    C->>M: GET job and attempts
    M->>P: Read current state and history
    M-->>C: Result and attempt history
```

This shows one valid ordering. A publisher confirm records broker acceptance. A mandatory return indicates a routing failure even with a positive confirm. The relay requires a positive confirm without a return. Delivery can precede publication finalization, so workers verify event content independently of publication status.

PostgreSQL holds the authoritative state machine. Three Spring scheduling threads independently invoke the dispatcher, relay and worker lease recovery. A short transaction locks eligible jobs with SKIP LOCKED, marks them QUEUED and inserts immutable events. QUEUED means durable intent. A separate relay claims one event per transaction, releases the connection, waits for RabbitMQ confirmation and checks for returns. A new transaction finalizes the event or schedules a publication retry.

PostgreSQL time drives eligibility and ownership expiry. A fresh UUID fences each publication attempt. If the database is unavailable after sending, the relay leaves the claim recoverable by expiry. Multiple instances can make progress concurrently without a distributed lock. A stale publisher can still send to RabbitMQ, so delivery is at least once. See the [message contract and crash windows](message-contract.md).

## Worker execution

Each replica uses a fixed number of Spring AMQP consumers sharing the classic execution queue. A listener validates the envelope and AMQP ID. The first short transaction checks the durable dispatch, then conditionally updates QUEUED to RUNNING with a matching version and attempts remaining. PostgreSQL serializes competing updates. Only the winner increments attempt_count, assigns its stable worker identity, obtains a fresh UUID token and sets lease expiry by database time. Inserting the RUNNING attempt is part of this transaction.

The listener invokes a registered JobType handler synchronously outside the transaction. Only the database supplies input. A second short transaction writes the result or a fixed failure description, clears ownership and updates exactly one matching attempt. The SQL checks RUNNING, dispatch version, attempt number, owner, token and unexpired database lease. A mismatched attempt rolls back the job write. Database timestamps drive duration and completion. The listener acknowledges only after the transactional method returns or a verified duplicate or stale delivery is identified.

Independent jobs can overlap on one or multiple replicas. Worker integration tests use the canonical V1 migration with disposable PostgreSQL and a test-only RabbitMQ topology. They cover conflicting claims, transactional rollback, stale ownership, invalid messages, terminal results and overlapping execution. Unit tests cover decimal precision, validation findings, interruption and persistence errors.

## Execution retries and idempotency

Submission and worker execution share the core payload contract. The worker classifies configured demo failures as retryable. Invalid persisted input and unexpected handler exceptions produce terminal failures with fixed error text. Data validation findings are successful reports. Database, broker and interruption errors follow the uncertain-delivery path.

After failure on attempt n, the policy computes min(initialDelayMs × 2^(n−1), maxDelayMs) by bounded doubling. If n is below maxAttempts and the failure is retryable, the fenced transaction closes the attempt as FAILED and writes RETRY_WAIT and a PostgreSQL deadline. Otherwise it commits terminal FAILED. A successful retry clears the job error and deadline. Earlier attempts retain their results. The listener ACKs only after commit. A failed write rolls back both changes and the consumer requests requeue after bounded backoff.

The existing scheduler handles due retries. It gives the same jobId a new dispatchVersion and outbox eventId. Only a matching QUEUED version can win the worker's conditional update. Old deliveries cannot claim a newer retry. Duplicates in RUNNING, RETRY_WAIT or terminal states leave attempts unchanged. Re-publication of a single outbox row retains its event ID and version. Workers never publish execution retries.

### Retry and redispatch

```mermaid
sequenceDiagram
    participant W as Worker
    participant P as PostgreSQL
    participant M as Scheduler and relay
    participant B as RabbitMQ
    W->>P: Commit FAILED attempt 1 and RETRY_WAIT with deadline
    W->>B: ACK v1
    M->>P: At deadline commit QUEUED v2 and new event
    M->>P: Claim new event
    M->>B: Publish v2
    B-->>M: Confirm with no return
    M->>P: Record publication
    B->>W: Deliver v2 to an available consumer
    W->>P: Claim v2 and insert attempt 2
    W->>W: Execute
    W->>P: Commit success and retain attempt 1
    W->>B: ACK v2
```

## Worker ownership and recovery

```mermaid
sequenceDiagram
    participant A as Worker A
    participant P as PostgreSQL
    participant M as Management
    participant B as RabbitMQ
    participant W as Worker B
    A->>P: Claim v1 with token A
    A->>P: Renew while lease is live
    Note over A,P: Renewals cease and database deadline passes
    M->>P: Lock expired job and recheck ownership
    alt Attempts remain
        M->>P: Commit ABANDONED and RETRY_WAIT
        M->>P: When due commit v2 and outbox event
        M->>B: Relay publishes v2
        B->>W: Deliver v2
        W->>P: Claim with fresh token B
    else Budget exhausted
        M->>P: Commit ABANDONED and terminal FAILED
    end
    opt Former worker resumes
        A->>P: Attempt completion with token A
        P-->>A: No matching live claim
    end
```

A committed claim starts one periodic task in a dedicated pool capped at four threads per worker. Renewal and completion each acquire the job row lock in a separate SQL statement before comparing lease_expires_at with PostgreSQL clock_timestamp(). This prevents lock waits from carrying an earlier expiry decision past the deadline. Both paths require RUNNING, matching dispatch version, attempt number, worker ID and UUID lease token.

The worker synchronizes task cleanup with any in-flight renewal. It never interrupts a reused consumer thread to signal lease loss. A rejected renewal stops the task and discards the result. A transient database error gives no ownership guarantee. Subsequent renewal and completion still require an unexpired lease. Handler exit closes the task before persistence, including exceptions and interruption. Database failures during completion leave recovery to PostgreSQL and the delivery is requeued.

Management pages through expired RUNNING jobs by expiry and ID. Each poll considers at most RECOVERY_BATCH_SIZE candidates. A local cursor advances even past failures and locked rows, resetting after a short or empty page or on restart. Each candidate gets an independent transaction with FOR UPDATE SKIP LOCKED. Recovery rechecks status, expiry and ownership, updates the job and closes its matching RUNNING attempt as ABANDONED. A mismatch rolls back just that job and logs its ID and a safe reason. Investigate repeated failures manually. Recovery never creates missing attempts. A remaining budget leads to RETRY_WAIT using the shared capped delay. Exhaustion leads to FAILED. Recovery creates neither a claim nor a dispatch. The normal scheduler later increments the version and inserts a fresh outbox event.

Before claim commit a crash leaves a delivery eligible for redelivery. After claim commit a duplicate cannot claim RUNNING, so recovery relies on the lease even if that duplicate is acknowledged. After completion commit a redelivery observes the durable outcome and is acknowledged without another attempt.

## Job state machine

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> QUEUED: due dispatch
    QUEUED --> RUNNING: claim
    RUNNING --> SUCCEEDED: result committed
    RUNNING --> FAILED: permanent failure or budget exhausted
    RUNNING --> RETRY_WAIT: retryable failure or expiry with budget
    RETRY_WAIT --> QUEUED: due redispatch
    PENDING --> CANCELLED
    RETRY_WAIT --> CANCELLED
    QUEUED --> CANCELLED
    SUCCEEDED --> [*]
    FAILED --> [*]
    CANCELLED --> [*]
```

An **attempt** starts at RUNNING and closes as SUCCEEDED, FAILED or ABANDONED. The schema also permits TIMED_OUT, which no current execution path writes. A FAILED attempt can belong to a SUCCEEDED job. Only a claim creates an attempt. The outbox has a separate PENDING → PUBLISHING → PUBLISHED lifecycle with a return to PENDING on publication failure.

## Persistence model

```mermaid
erDiagram
    jobs ||--o{ job_execution_attempts : records
    jobs ||--o{ outbox_events : dispatches
    jobs {
        uuid id PK
        varchar idempotency_key UK
        varchar status
        bigint dispatch_version
        int attempt_count
        int max_attempts
        timestamptz next_run_at
        uuid lease_token
        timestamptz lease_expires_at
    }
    job_execution_attempts {
        uuid id PK
        uuid job_id FK
        int attempt_number
        varchar worker_id
        uuid lease_token
        varchar status
    }
    outbox_events {
        uuid id PK
        uuid job_id FK
        bigint dispatch_version
        varchar status
        uuid claim_token
        int publish_attempts
    }
```

Selected columns only. Attempts are unique by (job_id, attempt_number) and events by (job_id, dispatch_version). An event may never cause an attempt, for example when cancellation wins. See [constraints and indexes](database-schema.md).

## Cancellation and limitations

The cancellation endpoint locks the job before checking its state. Scheduling, retry dispatch, claiming and concurrent cancellation serialize on that row. A committed claim prevents cancellation. A committed cancellation prevents future claims. History and outbox records are retained. Cancellation never interrupts running work.

A lease is a time-limited right to write. A paused worker may resume after losing it, and a hung handler can still have a healthy heartbeat. A prolonged network partition or scheduling pause can cause overlapping physical work. The database rejects stale results but cannot revoke an external action.

At-least-once delivery does not guarantee exactly-once execution. External effects still need idempotency because a crash may occur between an effect and recording completion.

## Runtime configuration

### Worker settings

| Variable | Default | Meaning |
| --- | ---: | --- |
| WORKER_ENABLED | true | Start the manual-acknowledgement consumer |
| WORKER_CONCURRENCY | 4 | Fixed consumers per replica, 1–64 |
| WORKER_PREFETCH | 1 | Unacknowledged deliveries per consumer, 1–100 |
| WORKER_LEASE_MS | 30000 | Worker ownership window, at least three heartbeat intervals |
| WORKER_HEARTBEAT_MS | 5000 | Positive delay between renewals for active handlers |
| RETRY_INITIAL_DELAY_MS | 1000 | Minimum wait after the first retryable execution failure |
| RETRY_MAX_DELAY_MS | 60000 | Maximum execution backoff, at least the initial delay |

Each consumer executes synchronously. A higher prefetch buffers deliveries without increasing execution concurrency. Keep the default for fair distribution. Configure these settings in .env for Compose or the process environment. Set WORKER_ENABLED=false to leave deliveries queued. Use a distinct WORKER_ID per JVM if overriding the generated identity.

### Management polling settings

Compose reads these overrides from the environment or .env. Direct JVM launches use process variables. Intervals are fixed delays after each poll completes. The scheduler and relay use independent threads.

| Variable | Default | Meaning |
| --- | ---: | --- |
| SCHEDULER_ENABLED | true | Dispatch eligible jobs |
| RECOVERY_ENABLED | true | Recover expired RUNNING claims |
| RECOVERY_INTERVAL_MS | 1000 | Delay between recovery polls |
| RECOVERY_BATCH_SIZE | 100 | Maximum candidates per recovery poll, one transaction per job |
| SCHEDULER_INTERVAL_MS | 1000 | Delay between scheduler polls |
| SCHEDULER_BATCH_SIZE | 100 | Maximum jobs per transaction |
| OUTBOX_ENABLED | true | Publish and reclaim outbox events |
| OUTBOX_INTERVAL_MS | 1000 | Delay between relay polls |
| OUTBOX_MAX_EVENTS | 10 | Maximum publications per cycle |
| OUTBOX_CLAIM_MS | 30000 | Ownership duration |
| OUTBOX_CONFIRM_TIMEOUT_MS | 5000 | Confirmation wait |
| OUTBOX_INITIAL_RETRY_MS | 1000 | First retry delay |
| OUTBOX_MAX_RETRY_MS | 60000 | Retry cap |

Numeric values must be positive. The claim must exceed the confirmation timeout. Allow headroom for connecting and database writes. The retry cap must be at least the initial delay. Disable scheduler and relay polling to inspect submissions in PENDING, or disable just the relay to inspect unpublished events.
