# Jobs API v1

Management accepts JSON at http://127.0.0.1:8080/api/v1/jobs. Swagger UI is at /swagger-ui/index.html. New submissions return PENDING. Later reads and idempotent replays can show QUEUED once the scheduler records durable dispatch intent. This state does not establish broker confirmation or execution. Future jobs wait until PostgreSQL time reaches nextRunAt. On dispatch nextRunAt becomes null and attemptCount stays unchanged. Execution and cancellation remain unavailable.

## Submit

```sh
curl -i http://127.0.0.1:8080/api/v1/jobs \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-1' \
  -d '{"type":"DEMO_TASK","payload":{"durationMs":2000,"failUntilAttempt":2},"scheduledAt":null,"maxAttempts":3}'
```

POST returns 201 with a Location path and the job representation. Omit scheduledAt or set it to null for immediate eligibility. Otherwise send an ISO-8601 timestamp with Z or an explicit offset (year 0001–9999). Past times are valid. Responses use UTC and storage has microsecond precision. maxAttempts defaults to 3 and accepts integers 1–10.

The required payload is a JSON object with at most 65,536 bytes in compact canonical UTF-8. Unknown fields are invalid. Only these shapes are supported.

| type | Example payload | Rules |
| --- | --- | --- |
| DEMO_TASK | `{"durationMs":2000,"failUntilAttempt":2}` | Integer durationMs 0–20000. Optional integer failUntilAttempt 0–10 defaults to 0. |
| REPORT_GENERATION | `{"records":[{"amount":120.50}]}` | 1–1000 objects with numeric amount. |
| DATA_VALIDATION | `{"records":[{"id":"record-1","amount":100}]}` | 1–1000 objects with string id and numeric amount. Blank IDs and negative amounts are allowed. |

## Submission idempotency

Each request without a key creates a new job. An optional Idempotency-Key must be nonblank and at most 128 characters. Keys are global, case-sensitive and retained with the job. Equivalent retries return 200 and the same job. Different input with that key returns 409.

The fingerprint includes type, payload, scheduledAt and maxAttempts. Object key order, equivalent numeric amounts, offset representations of the same instant and explicit versus omitted defaults do not affect it. Array order matters. Immediate scheduling hashes a null, never the server clock. This covers submission only. Future message delivery is at least once.

## Query

Replace JOB_ID with the returned UUID.

```sh
curl http://127.0.0.1:8080/api/v1/jobs/JOB_ID
curl 'http://127.0.0.1:8080/api/v1/jobs?status=PENDING&page=0&size=20'
curl http://127.0.0.1:8080/api/v1/jobs/JOB_ID/attempts
```

All three GET operations return 200 on success. A job contains id, type, payload, status, scheduledAt, nextRunAt, attemptCount, maxAttempts, result, lastError, createdAt, updatedAt and completedAt. Initially nextRunAt equals scheduledAt, attemptCount is zero and result, lastError and completedAt are null.

Lists return content, page, size, totalElements and totalPages. Status is an optional exact [job state](database-schema.md). Pages start at 0, size defaults to 20 (1–100), and the offset must fit a signed 32-bit integer. Sort order is createdAt descending then id descending. New inserts can shift subsequent pages.

History returns an array ordered by ascending attemptNumber. Each entry has id, jobId, attemptNumber, workerId, status, startedAt, finishedAt, errorMessage and durationMs. Existing jobs currently return [].

## Errors

Problem Details responses use application/problem+json and include status, title, detail and code. Invalid input returns 400 INVALID_REQUEST, unknown job or history returns 404 JOB_NOT_FOUND, conflicting reuse returns 409 IDEMPOTENCY_CONFLICT and unexpected failures return 500 INTERNAL_ERROR.
