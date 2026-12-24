# TaskForge
Distributed job scheduling and execution platform built with Java, Spring Boot, PostgreSQL and RabbitMQ.

## Milestone 2

Management accepts and persists jobs in PostgreSQL. **Jobs stay PENDING and are not yet executed.** Submit, retrieve, list and inspect empty execution history through the [jobs API](docs/api-contract.md). See the [database schema](docs/database-schema.md) for state definitions and constraints.

After starting Compose, try this in PowerShell.

```powershell
$jobs = 'http://127.0.0.1:8080/api/v1/jobs'
$job = Invoke-RestMethod -Method Post -Uri $jobs -ContentType 'application/json' -Body '{"type":"DEMO_TASK","payload":{"durationMs":2000}}'
Invoke-RestMethod "$jobs/$($job.id)"
Invoke-RestMethod "$jobs/$($job.id)/attempts"
```

Management initializes Flyway and serves Swagger UI. Both applications validate the schema and expose health and info. Workers have independent identities and internal HTTP ports. Scheduling, dispatch, consumers and cancellation remain planned.

The planned flow is submission → PostgreSQL → scheduled transactional outbox → RabbitMQ → workers → PostgreSQL. Delivery will be at least once. See [architecture and trade-offs](docs/architecture.md) and the [eight milestones](docs/development-plan.md).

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
