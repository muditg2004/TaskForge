# Reliability verification

Run from the repository root in Windows PowerShell with Java 21 and Docker Desktop. The Maven suite uses disposable PostgreSQL and RabbitMQ Testcontainers. Keep Docker running.

```powershell
.\mvnw.cmd -B -ntp clean verify
docker compose config --quiet
docker compose up -d --build --scale worker-service=2
docker compose ps
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/smoke-test.ps1
Get-Content scripts/check-invariants.sql -Raw | docker compose exec -T postgres psql -U taskforge -d taskforge -v ON_ERROR_STOP=1
docker compose exec -T rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers
```

Wait for healthy services before smoke testing. Use the configured database and user if different. The smoke script uses unique keys, leaves seven jobs in place and exits nonzero on failure. The SQL runs read-only and should return no rows. It checks counts, contiguous history, matching active ownership, deadlines, terminal cleanup and dispatch coverage. Races and replay require behavioral tests too.

## Local evidence

Baseline 23047b6 passed 75 tests. The revised suite passed 32 unit and 49 integration tests with zero failures, errors or skips. Inspect each module's target/surefire-reports and target/failsafe-reports after verification.

| Mechanism and scenario | Expected | Observed |
| --- | --- | --- |
| JobManagementApplicationIT, simultaneous submissions | One row per key | Identical requests returned one 201 and seven 200s. Conflicting requests returned 201 and 409. |
| API and PostgreSQL numeric boundaries | Exact round trip or HTTP 400 | JSONB expanded 1e1001 to 1002 digits and Jackson rejected that token. The API rejected out-of-range amounts and retrieved a 490 + 490 digit value intact. Canonical 65536 bytes and 1000 records passed, one more failed. |
| DispatchIT, corrupt ownership and missing history | Roll back only the bad job | A mismatched token left the job RUNNING while another entered RETRY_WAIT. With one slot, later jobs reached RETRY_WAIT and FAILED despite the missing attempt. |
| DispatchIT and WorkerApplicationIT, transaction races | One winner, stale writes fenced | Contending schedulers and publishers skipped locks or lost claims. Cancellation agreed with the guarded claim outcome. A locked renewal prevented recovery. A previous completion left the next attempt RUNNING. |
| Real broker plus simulated missing confirm record | Repeat publication with the same identity | DispatchIT observed identical bodies, stable ID and two publish attempts. Broker application stop and restart also preserved pending work. |
| Mock channel with database faults | Requeue uncertain writes | WorkerApplicationIT checked negative acknowledgement and rollback on attempt collision and failed retry persistence. These channel assertions alone do not prove broker behavior. |
| Public REST smoke and development SQL | Seven terminal histories and no violations | Immediate, scheduled, report, validation and retry jobs succeeded. Exhaustion failed twice. Cancellation had zero attempts. Replay returned the original ID. All 73 original job, attempt and event rows matched pre-run fingerprints. Both workers were UP, queues empty and SQL returned zero rows. |

## Isolated physical failures

After building the default TaskForge images above, run the following separately with default service settings and Compose supporting !override and !reset.

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/test-outages.ps1
```

The script creates a random Compose project using scripts/outages.yml, private volumes, ephemeral loopback ports and one worker. It restarts stopped dependencies in finally blocks and removes only its disposable project and volumes on exit. Never run the fault steps against the development project.

| Experiment | Expected | Observed |
| --- | --- | --- |
| Stop PostgreSQL during a 10 s job with a 6 s lease, 1 s heartbeat and two attempts | No false success, recover expired claim | Job b5e3eba6-2af4-4d10-b96f-3b2598ffcd79 logged uncertain renewal and requeue. The queue held one unacknowledged message. A second POST returned 500 and left no row. After restart the first attempt was ABANDONED and dispatch 2 SUCCEEDED. |
| Stop RabbitMQ after scheduling a job | Retain the event without consuming attempts | Job 9d01fbfc-df06-4d74-b613-63412b86541c stayed QUEUED with a PENDING event, BROKER_FAILURE and zero claims. After restart the event was PUBLISHED and the job SUCCEEDED on attempt 1. |
| Simulate lost publication bookkeeping by expiring that event's claim, requeue its replay via the broker API and inject invalid JSON content | Skip terminal replay, reject only the invalid body | The worker logged a skipped dispatch. Attempt count stayed at one, execution queue drained, exactly one deliberate DLQ entry remained before teardown and SQL found no violations. |

The broker and database stops were physical container outages. The missing confirm record was simulated, not a measured network failure. The management race fixtures use SQL to model worker transitions. Separate worker tests exercise the actual claim and renewal code. A heartbeat cannot detect every handler hang. Physical execution can overlap after lease expiry even though stale database writes are fenced. Delivery remains at least once. These local checks do not establish production availability.
