# TaskForge

[![Verify](https://github.com/muditg2004/TaskForge/actions/workflows/verify.yml/badge.svg?branch=main)](https://github.com/muditg2004/TaskForge/actions/workflows/verify.yml)

TaskForge schedules background jobs and records every execution attempt. A client can submit a job once, retry a timed-out request with the same key, and follow the job through delays, worker failures and retries using a single UUID.

The engineering problem is keeping a database write and a message delivery consistent when either service can fail. PostgreSQL stores the job and its dispatch intent together. RabbitMQ distributes work to competing consumers. A worker must claim the current dispatch in PostgreSQL before executing a predefined handler.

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

**Delivery is at least once.** A dispatch version prevents old messages from claiming a new retry. A lease token prevents a former owner from recording a stale result. External effects still need their own idempotency controls.

## Run locally

Use Docker with Linux containers and a recent Compose v2 or newer CLI. Run from the repository root in PowerShell, Bash or zsh. The first build needs network access. No host JDK is needed for Compose.

```sh
docker compose config --quiet
docker compose up -d --build --scale worker-service=2
docker compose ps
```

Wait for all five containers to be healthy. Each worker has its own identity and four consumers by default. Change the scale value to adjust replicas independently. Workers consume existing queued jobs on startup.

| Local service | Access |
| --- | --- |
| Management | [Swagger UI](http://127.0.0.1:8080/swagger-ui/index.html) · [OpenAPI JSON](http://127.0.0.1:8080/v3/api-docs) · [Health](http://127.0.0.1:8080/actuator/health) · [Info](http://127.0.0.1:8080/actuator/info) |
| RabbitMQ | [Management console](http://127.0.0.1:15672) · AMQP on 5672 |
| PostgreSQL | Loopback port 5432 |
| Workers | Internal port 8081 only |

Use the RabbitMQ user and password configured through `RABBITMQ_DEFAULT_USER` and `RABBITMQ_DEFAULT_PASS`. See [.env.example](.env.example) for local defaults. Configure overrides in an untracked `.env` before first startup. Initialized volumes retain their credentials. The job API has no authentication. Keep it local.

```sh
docker compose exec -T --index 1 worker-service wget -qO- http://127.0.0.1:8081/actuator/health
docker compose exec -T --index 2 worker-service wget -qO- http://127.0.0.1:8081/actuator/health
```

## Submit and inspect

In **PowerShell**, submit a job configured to fail once. Repeat the reads until the job succeeds. Expect two attempts in order, `FAILED` then `SUCCEEDED`.

```powershell
$jobs = 'http://127.0.0.1:8080/api/v1/jobs'
$body = '{"type":"DEMO_TASK","payload":{"durationMs":100,"failUntilAttempt":1},"maxAttempts":2}'
$job = Invoke-RestMethod $jobs -Method Post -ContentType 'application/json' -Body $body
Invoke-RestMethod "$jobs/$($job.id)"
Invoke-RestMethod "$jobs/$($job.id)/attempts"
```

Schedule another job five minutes ahead, then cancel it before it starts.

```powershell
$due = [DateTime]::UtcNow.AddMinutes(5).ToString('o')
$body = @{type='DEMO_TASK';payload=@{durationMs=100};scheduledAt=$due} | ConvertTo-Json
$waiting = Invoke-RestMethod $jobs -Method Post -ContentType 'application/json' -Body $body
Invoke-RestMethod "$jobs/$($waiting.id)/cancel" -Method Post
```

On **Linux/macOS**, submit a report and replace `JOB_ID` with the returned UUID.

```sh
jobs=http://127.0.0.1:8080/api/v1/jobs
curl -i "$jobs" -H 'Content-Type: application/json' -d '{"type":"REPORT_GENERATION","payload":{"records":[{"amount":0.1},{"amount":0.2}]}}'
curl "$jobs/JOB_ID"
curl "$jobs/JOB_ID/attempts"
```

| Handler | Behavior |
| --- | --- |
| `DEMO_TASK` | Wait for a specified duration and optionally fail through a selected attempt number. |
| `REPORT_GENERATION` | Compute count, sum, minimum and maximum with exact decimal arithmetic. |
| `DATA_VALIDATION` | Report blank IDs and negative amounts as findings in a successful result. |

Send `Idempotency-Key` to replay an equivalent submission safely. Conflicting input returns 409. Execution retries use capped exponential backoff. Only waiting jobs can be cancelled. See the [API reference](docs/api-contract.md) and [5–10 minute demo](docs/demo-guide.md).

## Build and verify

Set `JAVA_HOME` to JDK 21 and keep Docker running for Testcontainers. The Maven wrapper runs unit and integration tests. The image build skips tests, so run verification separately.

```powershell
.\mvnw.cmd -B -ntp clean verify
# Windows PowerShell only, with the Compose stack running
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/smoke-test.ps1
```

```sh
# Linux/macOS
sh mvnw -B -ntp clean verify
docker compose exec -T postgres psql -U taskforge -d taskforge -v ON_ERROR_STOP=1 < scripts/check-invariants.sql
```

Local verification passed 81 automated tests. Seven smoke jobs reached their expected terminal states. Separate isolated PostgreSQL and RabbitMQ outages demonstrated lease recovery and eventual publication. See [evidence and reproduction steps](docs/reliability-testing.md). Use `docker compose stop` to stop the development stack while retaining its data.

## Repository

| Path | Responsibility |
| --- | --- |
| [taskforge-core](taskforge-core) | Shared Java 21 library with JPA entities, repositories, payload validation, dispatch contract and backoff |
| [job-management-service](job-management-service) | Spring Boot 3.5.13 REST API, Flyway, scheduling, outbox publishing and recovery |
| [worker-service](worker-service) | Spring AMQP consumers, execution handlers, heartbeats and fenced writes |
| [database/migration](database/migration) | PostgreSQL 17.8 [schema and indexes](docs/database-schema.md) |
| [scripts](scripts) | PowerShell smoke and outage checks and read-only SQL |
| [.github/workflows](.github/workflows) | Java 21 Maven verification and Compose validation |

Read the [architecture and settings](docs/architecture.md), [RabbitMQ 4.1.8 contract](docs/message-contract.md), [interview guide](docs/interview-guide.md) and [milestone record](docs/development-plan.md).

## Boundaries and future work

PostgreSQL and RabbitMQ each run as a single instance. Polling adds latency, a hung handler can keep renewing, and history grows without automatic cleanup. Before wider deployment, evaluate access controls, retention, high availability and load tests. No production throughput or availability claim is made.
