# Architecture

## Foundation

Management and worker processes each use Spring MVC to serve Actuator. Only management exposes OpenAPI and runs Flyway. Both use a plain core JAR and have independent connection pools to the same PostgreSQL database and RabbitMQ broker. Neither executable depends on the other. Both explicitly scan core for shared JPA entities and repositories and validate the [schema](database-schema.md). Worker tests load V1 directly into disposable PostgreSQL before startup. Each worker resolves its identity once for logs and application use.

## Submission and reads

Management validates the [request](api-contract.md), materializes defaults and hashes canonical JSON. A READ COMMITTED transaction uses JDBC to insert a PENDING job with ON CONFLICT (idempotency_key) DO NOTHING. The unique index arbitrates concurrent submissions. PostgreSQL waits for an in-flight winner. After a conflict, a separate JPA query receives a fresh statement snapshot and compares the committed hash. Equivalent submissions replay the job and conflicting inputs return 409. Null keys remain independent. JDBC and JPA participate in the same transaction.

Job reads use dedicated response records. Listing uses stable descending creation time and UUID order. No submission writes attempts or outbox rows, sends AMQP messages or runs handlers.

Compose waits for both infrastructure services and then for management health before starting workers. Outside Compose, start management first. Health includes database and broker probes. A broker outage can therefore mark both services unhealthy even when database access still works.

Shared storage makes conditional updates and transaction boundaries straightforward. It couples deployments to schema compatibility and puts pressure on database connections as worker counts grow. Use backward-compatible migrations as the schema evolves.

## Scheduling and publication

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

## Worker ownership and recovery

A committed claim starts one periodic task in a dedicated pool capped at four threads per worker. Renewal and completion each acquire the job row lock in a separate SQL statement before comparing lease_expires_at with PostgreSQL clock_timestamp(). This prevents lock waits from carrying an earlier expiry decision past the deadline. Both paths require RUNNING, matching dispatch version, attempt number, worker ID and UUID lease token.

The worker synchronizes task cleanup with any in-flight renewal. It never interrupts a reused consumer thread to signal lease loss. A rejected renewal stops the task and discards the result. A transient database error gives no ownership guarantee. Subsequent renewal and completion still require an unexpired lease. Handler exit closes the task before persistence, including exceptions and interruption. Database failures during completion leave recovery to PostgreSQL and the delivery is requeued.

Management pages through expired RUNNING jobs by expiry and ID. Each poll considers at most RECOVERY_BATCH_SIZE candidates. A local cursor advances even past failures and locked rows, resetting after a short or empty page or on restart. Each candidate gets an independent transaction with FOR UPDATE SKIP LOCKED. Recovery rechecks status, expiry and ownership, updates the job and closes its matching RUNNING attempt as ABANDONED. A mismatch rolls back just that job and logs its ID and a safe reason. Investigate repeated failures manually. Recovery never creates missing attempts. A remaining budget leads to RETRY_WAIT using the shared capped delay. Exhaustion leads to FAILED. Recovery creates neither a claim nor a dispatch. The normal scheduler later increments the version and inserts a fresh outbox event.

Before claim commit a crash leaves a delivery eligible for redelivery. After claim commit a duplicate cannot claim RUNNING, so recovery relies on the lease even if that duplicate is acknowledged. After completion commit a redelivery observes the durable outcome and is acknowledged without another attempt.

## Cancellation and limitations

The cancellation endpoint locks the job before checking its state. Scheduling, retry dispatch, claiming and concurrent cancellation serialize on that row. A committed claim prevents cancellation. A committed cancellation prevents future claims. History and outbox records are retained. Cancellation never interrupts running work.

A lease is a time-limited right to write. A paused worker may resume after losing it, and a hung handler can still have a healthy heartbeat. A prolonged network partition or scheduling pause can cause overlapping physical work. The database rejects stale results but cannot revoke an external action.

At-least-once delivery does not guarantee exactly-once execution. External effects still need idempotency because a crash may occur between an effect and recording completion.
