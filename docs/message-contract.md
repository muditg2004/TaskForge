# Job dispatch contract v1

## RabbitMQ topology

Management declares the following durable resources. Both exchanges are direct and both queues are classic.

| Exchange | Routing key | Queue |
| --- | --- | --- |
| taskforge.jobs.exchange | job.execute | taskforge.jobs.execute.queue |
| taskforge.jobs.dlx | job.rejected | taskforge.jobs.dlq |

The execution queue sets x-dead-letter-exchange to taskforge.jobs.dlx and x-dead-letter-routing-key to job.rejected. No TTL or length limit is configured. Worker replicas compete for deliveries. Ready messages accumulate while workers are disabled. A single broker with persistent storage provides no replication or protection against volume loss.

## JSON message

```json
{
  "schemaVersion": 1,
  "eventId": "550e8400-e29b-41d4-a716-446655440001",
  "eventType": "JOB_EXECUTION_REQUESTED",
  "jobId": "550e8400-e29b-41d4-a716-446655440000",
  "dispatchVersion": 1,
  "occurredAt": "2026-12-25T05:00:00Z"
}
```

The shared JobExecutionRequested record carries the outbox UUID, authoritative job UUID, incremented dispatch version and PostgreSQL transaction timestamp in UTC. Job input stays in PostgreSQL. The publisher sends the stored JSONB text as UTF-8 application/json with delivery mode 2 and message ID equal to eventId. JSON key order is insignificant. Every retry reads the same stored body. The unique per-attempt claim UUID correlates confirms separately from the stable message ID.

| Field | Consumer rule |
| --- | --- |
| schemaVersion | Integer 1 |
| eventType | Exact string `JOB_EXECUTION_REQUESTED` |
| eventId | Canonical UUID of the outbox row, identical to the AMQP message ID |
| jobId | Canonical UUID of the durable job |
| dispatchVersion | Positive integer fitting a signed long, incremented on each new dispatch |
| occurredAt | UTC instant ending in Z from the scheduler transaction |

Duplicate fields, extra fields and trailing tokens fail decoding. The body must match the persisted event. Rejection uses `basicReject(tag, false)`. Ordinary handler failures are recorded in PostgreSQL and do not go to the DLQ.

## Scheduler transaction

The scheduler locks a bounded set of PENDING or RETRY_WAIT rows with remaining attempts and a non-null next_run_at at or before PostgreSQL now(). It orders by next_run_at then id and skips locked rows using FOR UPDATE SKIP LOCKED. Concurrent polls can pass a locked job. Later polls revisit eligible rows.

The transaction changes status to QUEUED, clears next_run_at, updates updated_at, increments dispatch_version and inserts one PENDING outbox row per job. An insert conflict rolls back the entire batch. **QUEUED means durable dispatch intent.** Broker publication may still be pending. The scheduler never sends messages or increments attempt_count.

## Publisher lifecycle

1. Lock one due PENDING event or expired PUBLISHING event using SKIP LOCKED. Replace the token, set expiry using database time, increment publish_attempts and commit PUBLISHING.
2. Outside the transaction, publish to the execution exchange with mandatory routing and correlated confirms. Spring AMQP 3.2.9 records a returned message on CorrelationData before completing the confirm future. Require both a positive ack and no return. An ack alone can accompany an unroutable message. Connection and confirmation timeouts default to five seconds each.
3. In a new transaction, record PUBLISHED and published_at on success. Otherwise record a bounded outcome code and move back to PENDING with a new next_publish_at. Both paths clear ownership. Success also clears the last error.
4. Both writes require matching event ID, PUBLISHING state, current token and unexpired database ownership. A zero-row update leaves the newer owner's state untouched.

The relay claims one event at a time and processes at most ten per poll by default. Negative confirms, returns, timeouts, interrupted waits and broker failures are retriable. Delays double from 1 to 2, 4, 8, 16, 32 and then 60 seconds, staying capped without a terminal retry limit. These retries only affect publication. No execution attempts are created.

## Failure windows

Before scheduler commit, a crash rolls back both writes. After commit, a pending event survives restart. A crash after claiming leaves an expiring claim. Losing database access after sending or crashing between broker acceptance and recording success can cause duplicate delivery. Expired ownership can be reclaimed directly.

Delivery is at least once. The publisher claim token fences PostgreSQL writes only. A stale publisher can still send to RabbitMQ after expiry. Worker claims fence database transitions. External effects will still need idempotency.

## Consumer decisions

Workers parse raw JSON and require the six v1 fields, canonical UUIDs, positive integral dispatchVersion, UTC occurredAt and an AMQP message ID matching eventId. The outbox row must match the event ID, job ID, event type, version and stored JSON. Publication status is deliberately ignored because delivery can precede the relay's final database commit.

| Observation | Manual disposition |
| --- | --- |
| Malformed envelope, unsupported contract or unknown/mismatched dispatch | Reject without requeue to route to the DLQ |
| Verified older dispatch, already claimed or finished job | Acknowledge without starting another attempt |
| Handler success, retryable failure or terminal failure | Acknowledge after the job state (including any retry deadline) and attempt commit |
| Stale completion ownership | Discard the fenced result and acknowledge the stale delivery |
| Database exception or uncertain commit | Wait one second, then negatively acknowledge with requeue |
| Interrupted handler | Restore interrupt status and negatively acknowledge with requeue |

A requeued delivery verifies the database again. If a worker dies before committing a claim, redelivery can claim the job. After commit, duplicate messages observe RUNNING and are acknowledged. Heartbeats renew live claims. Management recovers expired claims from PostgreSQL independently of RabbitMQ. It records ABANDONED and either schedules a retry or exhausts the budget. A worker that resumes too late cannot renew or complete an expired claim.

Cancellation keeps existing outbox rows. If publication has already happened or is still pending, a consumer verifies the event and acknowledges the CANCELLED job as stale without creating an attempt. A committed completion also survives a crash before ACK.

A live heartbeat cannot detect every handler hang. Lease expiry establishes loss of authority, not physical termination. At-least-once delivery and possible overlapping execution mean external effects need independent idempotency. There is no exactly-once guarantee.

A retryable execution failure with remaining budget leaves the job in RETRY_WAIT until the PostgreSQL deadline. The scheduler then issues a fresh eventId and increments dispatchVersion for the same jobId. Earlier deliveries cannot claim this newer version. In contrast, publication retries preserve all three identifiers.

## Inspection

```sh
docker compose exec postgres psql -U taskforge -d taskforge -c "select job_id, dispatch_version, status, publish_attempts, last_error from outbox_events order by created_at desc limit 20"
docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers
```

Use the RabbitMQ management UI's requeue option if inspecting a message. Reading a live queue can change delivery metadata or order.
