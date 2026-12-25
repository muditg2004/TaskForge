# TaskForge
Distributed job scheduling and execution platform built with Java, Spring Boot, PostgreSQL and RabbitMQ.

## Milestone 7

See [reliability testing](docs/reliability-testing.md) for Windows smoke checks, read-only SQL diagnostics and isolated outage experiments.

Immediate and scheduled jobs run on independently scalable workers. Management accepts PENDING jobs, records QUEUED dispatch intent and publishes through the outbox. A worker claims the job as RUNNING, executes a predefined handler and commits SUCCEEDED, RETRY_WAIT or FAILED with its attempt history. QUEUED alone does not guarantee broker publication. See the [jobs API](docs/api-contract.md), [database schema](docs/database-schema.md) and [message contract](docs/message-contract.md).

After starting Compose, try this in PowerShell.

```powershell
$jobs = 'http://127.0.0.1:8080/api/v1/jobs'
$job = Invoke-RestMethod -Method Post -Uri $jobs -ContentType 'application/json' -Body '{"type":"DEMO_TASK","payload":{"durationMs":2000}}'
Invoke-RestMethod "$jobs/$($job.id)"
Invoke-RestMethod "$jobs/$($job.id)/attempts"
```

Repeat the GET requests to inspect the final result and attempt. Management owns Flyway and declares the RabbitMQ topology. Both applications validate the schema and expose health and info. Workers have independent identities and internal HTTP ports. Starting workers also processes existing queued messages.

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

### Execution retries

The worker classifies configured DEMO_TASK failures as retryable. PostgreSQL stores the next eligible time in RETRY_WAIT. The scheduler redispatches the same job with a new version and event ID when due. Backoff doubles from 1 second to a cap of 60 seconds by default. Both delay settings are positive integer milliseconds. Scheduling and broker transit can add time.

Try this after the PowerShell example above. Poll the two GET requests until the job reaches SUCCEEDED. Expect FAILED, FAILED, SUCCEEDED in the history. The budget includes the first execution.

```powershell
$retry = Invoke-RestMethod -Method Post -Uri $jobs -ContentType 'application/json' -Body '{"type":"DEMO_TASK","payload":{"durationMs":100,"failUntilAttempt":2},"maxAttempts":3}'
Invoke-RestMethod "$jobs/$($retry.id)"
Invoke-RestMethod "$jobs/$($retry.id)/attempts"
```

Outbox publication retries resend a single event without spending job attempts. A worker heartbeat extends only a current, unexpired claim. If renewals stop, management records ABANDONED after expiry and applies the same attempt budget and backoff. Configure both services with the same retry settings.

### Cancel a waiting job

```powershell
$due = [DateTime]::UtcNow.AddMinutes(5).ToString('o')
$body = @{type='DEMO_TASK';payload=@{durationMs=100};scheduledAt=$due} | ConvertTo-Json
$waiting = Invoke-RestMethod -Method Post -Uri $jobs -ContentType 'application/json' -Body $body
Invoke-RestMethod -Method Post -Uri "$jobs/$($waiting.id)/cancel"
```

Cancellation is non-preemptive. It accepts PENDING, QUEUED and RETRY_WAIT jobs, and repeating it returns the same CANCELLED job. RUNNING, SUCCEEDED and FAILED return 409. Messages already in RabbitMQ can still arrive and will be acknowledged without execution.

Delivery is at least once. Expiry proves loss of ownership, not that an old handler stopped. A hung handler can keep renewing. Use idempotency at external systems because database fencing cannot guarantee exactly-once execution or external effects.

Delivery is at least once. See [architecture and trade-offs](docs/architecture.md) and the [eight milestones](docs/development-plan.md).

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

## Run with Docker

Use Docker with Linux containers and the Compose V2 command interface. From the repository root, optionally copy .env.example to .env before first startup. Defaults are for local development only. Existing volumes retain initialized credentials.

```sh
docker compose config --quiet
docker compose up -d --build --scale worker-service=2
docker compose ps
docker compose logs -f worker-service
```

Wait for five healthy containers. Management starts after PostgreSQL and RabbitMQ, then workers start after management health succeeds.

- [Management health](http://127.0.0.1:8080/actuator/health) and [info](http://127.0.0.1:8080/actuator/info)
- [Swagger UI](http://127.0.0.1:8080/swagger-ui/index.html) and [OpenAPI](http://127.0.0.1:8080/v3/api-docs)
- [RabbitMQ UI](http://127.0.0.1:15672) uses taskforge / local_mq by default. AMQP listens on localhost port 5672 and PostgreSQL on 5432.
- Check each worker internally with the commands below. Change the path to /actuator/info for info.

```sh
docker compose exec --index 1 worker-service wget -qO- http://127.0.0.1:8081/actuator/health
docker compose exec --index 2 worker-service wget -qO- http://127.0.0.1:8081/actuator/health
docker compose down
```

Down preserves both data volumes. Host ports bind only to loopback. There is no authentication on the application endpoints. Keep this setup local.

## Develop with Java 21

Set JAVA_HOME to a JDK 21 installation. Keep Docker running for Testcontainers. Use sh mvnw on Unix or .\mvnw.cmd on Windows. Start from a stopped Compose stack to avoid port conflicts.

```sh
sh mvnw clean verify
docker compose up -d --wait postgres rabbitmq
java -Duser.timezone=UTC -jar job-management-service/target/job-management-service-1.0.0.jar
# In another terminal after management is healthy
java -Duser.timezone=UTC -jar worker-service/target/worker-service-1.0.0.jar
```

Surefire runs unit tests when present. Failsafe starts fresh PostgreSQL and RabbitMQ containers per application during verify. Docker failures fail the build. UTC avoids legacy time zone aliases rejected by PostgreSQL.

Direct JVM launches read process variables. Export any customized values from .env.example yourself. DB_HOST, DB_PORT, RABBITMQ_HOST and RABBITMQ_PORT default to localhost and the standard ports. Set WORKER_ID per process to override its generated UUID. For multiple local JVM workers, assign distinct SERVER_PORT values. Compose generates worker IDs automatically.

## Repository and versions

- taskforge-core is a plain JAR containing shared entities, enums and repository interfaces.
- job-management-service and worker-service build executable JARs and separate images from the repository root.
- database/migration is the single SQL source. Maven copies V1 into management at db/migration and into worker test resources only. Rebuild after adding migrations.
- docs contains the design and roadmap. scripts is reserved for development tooling. .github/workflows runs verification on pushes and pull requests.

Maven Wrapper 3.3.4 selects Maven 3.9.16. Spring Boot 3.5.13 manages Spring Data 2025.0.10, Actuator, AMQP, PostgreSQL JDBC 42.7.10, Flyway 11.7.2, JUnit Jupiter 5.12.2 and Surefire/Failsafe 3.5.5. Springdoc is 2.8.16 and Testcontainers is 1.21.4. Containers use Temurin 21.0.10+7 Alpine, PostgreSQL 17.8 and RabbitMQ 4.1.8 management.
