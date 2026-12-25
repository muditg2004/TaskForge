# Jobs API v1

Management accepts JSON at http://127.0.0.1:8080/api/v1/jobs. Swagger UI is at /swagger-ui/index.html. New submissions return PENDING. Later reads and idempotent replays show the current state. Future jobs wait until PostgreSQL time reaches nextRunAt. At QUEUED, nextRunAt becomes null and attemptCount stays unchanged. A worker claim increments attemptCount and creates a RUNNING attempt. Poll GET by UUID for SUCCEEDED, FAILED or CANCELLED.

## Routes

Use JSON for submissions. All suffixes below are relative to `/api/v1/jobs`. There is no user authentication or per-user key scope.

| Method | Suffix | Success | Client errors |
| --- | --- | --- | --- |
| POST | collection | 201 with Location, 200 on equivalent replay | 400 invalid request, 409 key conflict |
| GET | collection | 200 page | 400 invalid filter or pagination |
| GET | `/{id}` | 200 job | 400 invalid UUID, 404 missing |
| GET | `/{id}/attempts` | 200 array | 400 invalid UUID, 404 missing |
| POST | `/{id}/cancel` | 200 job | 400 invalid UUID, 404 missing, 409 state conflict |

The [message contract](message-contract.md) describes the internal six-field v1 event, routing, delivery decisions and dead-letter queue. REST clients never publish directly.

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

Validation IDs must be UTF-8 strings without NUL. Duplicate keys and trailing JSON tokens are rejected. Omitted or null maxAttempts uses the default.

### Numeric range

After removing trailing fractional zeros, amounts may have at most 490 integer digits and 490 fractional places. Exponents count by expanded value. For example, 1e489 and 1e-490 fit, while 1e490, 1e-491 and 1e1001 return HTTP 400. PostgreSQL JSONB expands exponents. Even a sum of 1000 mixed-scale values fits within 493 integer digits and 490 fractional places, below Jackson's 1000-digit parsing limit. No rounding or historical rewrite is applied.

## Submission idempotency

Each request without a key creates a new job. An optional Idempotency-Key must be nonblank and at most 128 characters. Keys are global, case-sensitive and retained with the job. Equivalent retries return 200 and the same job. Different input with that key returns 409.

The fingerprint includes type, payload, scheduledAt and maxAttempts. Object key order, equivalent numeric amounts, offset representations of the same instant and explicit versus omitted defaults do not affect it. Array order matters. Immediate scheduling hashes a null, never the server clock. This covers submission only. Future message delivery is at least once.

## Response examples

An illustrative 201 response to the submission above has `Location: /api/v1/jobs/550e8400-e29b-41d4-a716-446655440000` and this body.

```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "type": "DEMO_TASK",
  "payload": {"durationMs": 2000, "failUntilAttempt": 2},
  "status": "PENDING",
  "scheduledAt": "2026-12-25T05:00:00Z",
  "nextRunAt": "2026-12-25T05:00:00Z",
  "attemptCount": 0,
  "maxAttempts": 3,
  "result": null,
  "lastError": null,
  "createdAt": "2026-12-25T05:00:00Z",
  "updatedAt": "2026-12-25T05:00:00Z",
  "completedAt": null
}
```

History during the first retry wait could look like this.

```json
[{
  "id": "550e8400-e29b-41d4-a716-446655440002",
  "jobId": "550e8400-e29b-41d4-a716-446655440000",
  "attemptNumber": 1,
  "workerId": "550e8400-e29b-41d4-a716-446655440003",
  "status": "FAILED",
  "startedAt": "2026-12-25T05:00:01Z",
  "finishedAt": "2026-12-25T05:00:03Z",
  "errorMessage": "DEMO_TASK configured failure",
  "durationMs": 2000
}]
```

## Query

Replace JOB_ID with the returned UUID.

```sh
curl http://127.0.0.1:8080/api/v1/jobs/JOB_ID
curl 'http://127.0.0.1:8080/api/v1/jobs?status=PENDING&page=0&size=20'
curl http://127.0.0.1:8080/api/v1/jobs/JOB_ID/attempts
```

All three GET operations return 200 on success. A job contains id, type, payload, status, scheduledAt, nextRunAt, attemptCount, maxAttempts, result, lastError, createdAt, updatedAt and completedAt. Initially nextRunAt equals scheduledAt, attemptCount is zero and result, lastError and completedAt are null.

Lists return content, page, size, totalElements and totalPages. Status is an optional exact [job state](database-schema.md). Pages start at 0, size defaults to 20 (1–100), and the offset must fit a signed 32-bit integer. Sort order is createdAt descending then id descending. New inserts can shift subsequent pages.

History returns an array ordered by ascending attemptNumber. Each entry has id, jobId, attemptNumber, workerId, status, startedAt, finishedAt, errorMessage and durationMs. Before a claim the array is empty. A RUNNING attempt has no finish time or duration yet.

## Execution results

- DEMO_TASK sleeps for durationMs. If attemptNumber is at most failUntilAttempt, execution fails with the fixed error "DEMO_TASK configured failure". The example above therefore fails on attempt 1. Use failUntilAttempt 0 for success, e.g. `{"durationMs":2000,"attemptNumber":1}`.
- REPORT_GENERATION returns `{"recordCount":2,"sum":200.50,"minimum":80.00,"maximum":120.50}` for amounts 80 and 120.50. Arithmetic uses BigDecimal. JSON number formatting may omit trailing zeros. Empty input is rejected at submission with 400 and treated as invalid by the handler.
- DATA_VALIDATION returns `{"total":1,"valid":0,"invalid":1,"findings":[{"index":0,"code":"BLANK_ID"},{"index":0,"code":"NEGATIVE_AMOUNT"}]}` for a single record with a blank ID and negative amount. Findings use zero-based input order, ID first. A record with two findings counts once as invalid. These findings yield SUCCEEDED.

## Retry behavior

maxAttempts includes the first execution. With failUntilAttempt=2 and maxAttempts=3 the example fails twice and succeeds on attempt 3. With failUntilAttempt=3 it fails three times and stops. A budget of 1 permits no retry.

Poll the same job ID throughout. During RETRY_WAIT the failed attempt is already visible in history, lastError contains a sanitized description, nextRunAt is the earliest eligible time and completedAt and result are null. The default waits are 1, 2, 4, 8, 16, 32, then 60 seconds. Actual start times also include polling and delivery time. Only a successful claim increments attemptCount.

Success clears lastError and nextRunAt, persists the final result and preserves earlier FAILED attempts. Invalid stored payloads, unclassified handler errors and exhausted retry budgets produce terminal FAILED with no nextRunAt. All terminal states set completedAt.

## Worker expiry and cancellation

While a handler runs, the worker renews its lease. If ownership expires, management closes the attempt as ABANDONED with errorMessage "Worker lease expired". The finish time reflects recovery, which may be later than the worker's actual stop time. The job enters RETRY_WAIT if budget remains or FAILED when exhausted. A later successful attempt keeps the earlier history.

```sh
curl -i -X POST http://127.0.0.1:8080/api/v1/jobs/JOB_ID/cancel
```

Send no body. The endpoint returns the standard job representation on success.

| State at lock acquisition | HTTP | Effect |
| --- | --- | --- |
| PENDING, QUEUED, RETRY_WAIT | 200 | Set CANCELLED, completedAt and updatedAt. Clear nextRunAt, result, lastError and lease fields. |
| CANCELLED | 200 | Return the existing job unchanged, including its original completion timestamp. |
| RUNNING, SUCCEEDED, FAILED | 409 | CANCELLATION_CONFLICT. Leave the job and any active handler untouched. |
| Unknown job UUID | 404 | JOB_NOT_FOUND. |

Cancellation preserves all attempts, including earlier failures. A worker that wins the claim race receives ownership and cancellation returns 409. If cancellation wins, the worker skips the message. The system cannot undo external effects already performed.

## Errors

Problem Details responses use application/problem+json and include status, title, detail and code. Invalid input returns 400 INVALID_REQUEST, unknown job or history returns 404 JOB_NOT_FOUND, conflicting reuse returns 409 IDEMPOTENCY_CONFLICT and unexpected failures return 500 INTERNAL_ERROR.
