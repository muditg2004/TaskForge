# Architecture

## Foundation

Management and worker processes each use Spring MVC to serve Actuator. Only management exposes OpenAPI and runs Flyway. Both use a plain core JAR and have independent connection pools to the same PostgreSQL database and RabbitMQ broker. Neither executable depends on the other. Both explicitly scan core for shared JPA entities and repositories and validate the [schema](database-schema.md). Worker tests load V1 directly into disposable PostgreSQL before startup. Each worker resolves its identity once for logs and application use.

## Submission and reads

Management validates the [request](api-contract.md), materializes defaults and hashes canonical JSON. A READ COMMITTED transaction uses JDBC to insert a PENDING job with ON CONFLICT (idempotency_key) DO NOTHING. The unique index arbitrates concurrent submissions. PostgreSQL waits for an in-flight winner. After a conflict, a separate JPA query receives a fresh statement snapshot and compares the committed hash. Equivalent submissions replay the job and conflicting inputs return 409. Null keys remain independent. JDBC and JPA participate in the same transaction.

Job reads use dedicated response records. Listing uses stable descending creation time and UUID order. No submission writes attempts or outbox rows, sends AMQP messages or runs handlers.

Compose waits for both infrastructure services and then for management health before starting workers. Outside Compose, start management first. Health includes database and broker probes. A broker outage can therefore mark both services unhealthy even when database access still works.

Shared storage makes conditional updates and transaction boundaries straightforward. It couples deployments to schema compatibility and puts pressure on database connections as worker counts grow. Use backward-compatible migrations as the schema evolves.

## Scheduling and publication

PostgreSQL holds the authoritative state machine. Two Spring scheduling threads independently invoke the dispatcher and relay. A short transaction locks eligible jobs with SKIP LOCKED, marks them QUEUED and inserts immutable events. QUEUED means durable intent. A separate relay claims one event per transaction, releases the connection, waits for RabbitMQ confirmation and checks for returns. A new transaction finalizes the event or schedules a publication retry.

PostgreSQL time drives eligibility and ownership expiry. A fresh UUID fences each publication attempt. If the database is unavailable after sending, the relay leaves the claim recoverable by expiry. Multiple instances can make progress concurrently without a distributed lock. A stale publisher can still send to RabbitMQ, so delivery is at least once. See the [message contract and crash windows](message-contract.md).

## Planned execution model

Workers will check dispatch versions and atomically claim eligible jobs. They will run predefined handlers outside the claim transaction, renew leases and guard completion with the lease token. Recovery can redispatch expired claims with a new version. Stale messages and stale completions must leave current state intact.

Retries will use durable deadlines and exponential backoff. Cancellation will compete through conditional state transitions. Acknowledgements follow durable decisions. External effects still need idempotency because a crash may occur between an effect and recording completion.
