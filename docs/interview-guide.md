# TaskForge interview guide

## Thirty-second introduction

TaskForge runs predefined background jobs now or at a future time. The API returns a job ID before execution. PostgreSQL tracks eligibility, attempts and ownership. RabbitMQ distributes work to multiple workers. The interesting case is a crash between a database commit and a message acknowledgement. The system can see the same message again and still preserve one durable claim per dispatch.

Use the [live demo](demo-guide.md) to show a failed first attempt and a successful second attempt under one ID. Then draw the [retry sequence](architecture.md#retry-and-redispatch).

## Walk through the code

| Question | Classes to open | Decision and cost |
| --- | --- | --- |
| Can a client retry a POST? | JobController, Submission, JobPayload, JobService | A unique key and canonical request hash distinguish replay from conflicting input. A client must supply a key, and stored keys have no automatic expiry. |
| Who decides when to run? | DispatchPolling, JobDispatcher | Database time and row locks coordinate due work. Skipping locked rows allows progress but gives up strict ordering. |
| What survives a broker outage? | OutboxStore, OutboxRelay, EventPublisher | Dispatch intent commits with the job transition. Separate publish and finalize steps permit duplicates and require polling. |
| Can two workers win? | DispatchMessage, ExecutionConsumer, ExecutionStore | A conditional update and attempt insert commit together. The losing consumer acknowledges a verified duplicate. Every delivery requires database access. |
| What should be retried? | HandlerRegistry, ExecutionOutcome, RetryPolicy, RetryBackoff | Configured demo failures can retry. Invalid input fails permanently. Stored deadlines survive restart but add scheduling latency. |
| What if a worker disappears? | Heartbeats, RecoveryPolling, LeaseRecovery | Expiry allows recovery. A new token fences old writes. A long pause can still cause overlapping work. |
| Can cancellation interrupt execution? | JobService.cancel, ExecutionStore.claim | The first committed transition wins. A running handler is left alone, avoiding a false promise of reversing external effects. |

## Failure questions

- **Broker accepts an event but the relay crashes.** Its claim expires. The next relay can resend the same event ID and version. A publisher confirm says nothing about handler completion.
- **Worker dies before claim commit.** The transaction rolls back and the unacknowledged delivery can be redelivered. After claim commit, recovery instead depends on lease expiry.
- **Worker finishes but the ACK is lost.** Redelivery finds a completed job. The consumer skips it without incrementing the attempt count.
- **Database disappears during execution.** Uncertain persistence causes requeue. An expired token cannot complete the job after reconnection. See the [physical outage evidence](reliability-testing.md#isolated-physical-failures).
- **A handler hangs while heartbeats continue.** The claim can remain live indefinitely. A lease measures renewal, not progress.
- **One expired job has inconsistent history.** Its transaction rolls back and logs the job ID. The scan advances so other jobs can recover. Manual investigation is required.

## Alternatives to discuss

| Alternative | Why the current design differs |
| --- | --- |
| Publish directly after inserting the job | A crash between writes could lose the dispatch. The outbox makes pending work discoverable. |
| Poll PostgreSQL directly from all workers | Simpler infrastructure, but queue delivery, prefetch and broker dead-letter routing would become application concerns. |
| Requeue immediately for every handler failure | Immediate redelivery can create a hot loop. Persisted deadlines distinguish execution backoff from transport recovery. |
| Hold the database lock throughout a handler | Long transactions tie up connections and block other transitions. Short claims require renewal and conditional completion instead. |
| Keep retry timers in JVM memory | Timers disappear on restart and complicate coordination between processes. PostgreSQL deadlines are visible to every scheduler. |

## Resume bullets

- Built a Java 21 and Spring Boot job scheduler with REST submission, idempotency keys, PostgreSQL attempt history and independently scalable RabbitMQ workers.
- Implemented transactional outbox publishing, versioned dispatch, lease-based worker recovery and capped exponential retries with conditional PostgreSQL updates.
- Verified failure handling with 81 automated tests, a two-worker Compose smoke test and isolated PostgreSQL and RabbitMQ outage experiments.
