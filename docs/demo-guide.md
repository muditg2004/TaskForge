# TaskForge in 5–10 minutes

Use one Windows PowerShell session from the repository root. Build images ahead of the interview if downloads are slow. Use default Compose settings and leave the stack running. Each run adds seven demo jobs and the separate smoke test adds seven more.

## 1. Start and inspect the stack (1 minute)

```powershell
docker compose up -d --build --scale worker-service=2
docker compose ps
Invoke-RestMethod http://127.0.0.1:8080/actuator/health
docker compose exec -T --index 1 worker-service wget -qO- http://127.0.0.1:8081/actuator/health
docker compose exec -T --index 2 worker-service wget -qO- http://127.0.0.1:8081/actuator/health
```

Wait for five healthy containers and three UP responses. Open [Swagger](http://127.0.0.1:8080/swagger-ui/index.html). The management service owns the schema and the queue declarations. Workers share the queue and have independent identities.

## 2. Submit once, replay and inspect history (2 minutes)

These helpers send JSON and poll for at most 60 seconds plus the last HTTP request. The key changes for each submission unless explicitly reused.

```powershell
$ErrorActionPreference = 'Stop'
$jobs = 'http://127.0.0.1:8080/api/v1/jobs'
function Submit-DemoJob($Spec, $Key = [guid]::NewGuid().ToString()) {
    $body = ConvertTo-Json $Spec -Depth 8 -Compress
    Invoke-RestMethod $jobs -Method Post -Body $body -ContentType 'application/json' `
        -Headers @{'Idempotency-Key'=$Key} -TimeoutSec 10
}
function Show-DemoJob($Job) {
    $url = "$jobs/$($Job.id)"
    $limit = [DateTime]::UtcNow.AddSeconds(60)
    do {
        $state = Invoke-RestMethod $url -TimeoutSec 10
        if ($state.status -in 'SUCCEEDED','FAILED','CANCELLED') {
            $state | Select-Object id,status,attemptCount,result,lastError | Format-List
            $history = Invoke-RestMethod "$url/attempts" -TimeoutSec 10
            $history | Format-Table attemptNumber,workerId,status,durationMs
            return
        }
        Start-Sleep -Milliseconds 500
    } while ([DateTime]::UtcNow -lt $limit)
    throw "Still waiting for $url"
}
$key = [guid]::NewGuid().ToString()
$spec = @{type='DEMO_TASK';payload=@{durationMs=500}}
$first = Submit-DemoJob $spec $key
$replay = Submit-DemoJob $spec $key
$first.id -eq $replay.id
Show-DemoJob $first
```

Expect True, one SUCCEEDED job and one attempt. The same key with different content would return HTTP 409. An HTTP retry and a worker retry solve different problems.

## 3. Schedule and cancel (1 minute)

```powershell
$spec.scheduledAt = [DateTime]::UtcNow.AddSeconds(12).ToString('o')
$later = Submit-DemoJob $spec
$later | Select-Object status,nextRunAt,attemptCount
$spec.scheduledAt = [DateTime]::UtcNow.AddMinutes(5).ToString('o')
$waiting = Submit-DemoJob $spec
Invoke-RestMethod "$jobs/$($waiting.id)/cancel" -Method Post | Select-Object status,attemptCount
Show-DemoJob $later
```

The first job starts PENDING with zero attempts and runs when due. The second returns CANCELLED with zero attempts. A worker that claims first changes the cancellation response to 409.

## 4. Run the other handlers (1 minute)

```powershell
$report = Submit-DemoJob @{type='REPORT_GENERATION';payload=@{records=@(@{amount=80},@{amount=120.50})}}
$check = Submit-DemoJob @{type='DATA_VALIDATION';payload=@{records=@(@{id='';amount=-1})}}
Show-DemoJob $report
Show-DemoJob $check
(Invoke-RestMethod "$jobs/$($check.id)").result.findings | Format-Table
```

The report sums to 200.5. Validation succeeds with one invalid record and two findings, BLANK_ID and NEGATIVE_AMOUNT. Business findings do not trigger a retry.

## 5. Compare retry with exhaustion (1 minute)

```powershell
$retry = @{type='DEMO_TASK';maxAttempts=2;payload=@{durationMs=100;failUntilAttempt=1}}
$success = Submit-DemoJob $retry
$retry.payload.failUntilAttempt = 2
$exhausted = Submit-DemoJob $retry
Show-DemoJob $success
Show-DemoJob $exhausted
Invoke-RestMethod "$jobs/$($success.id)/attempts" | ConvertTo-Json -Depth 5
```

Expect FAILED then SUCCEEDED for the first job and two FAILED attempts for the second. Explain that the first failure commits a retry deadline before acknowledgement. The scheduler creates another dispatch when due. Worker assignment can vary.

## 6. Inspect transport and verify consistency (1–2 minutes)

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/smoke-test.ps1
if ($LASTEXITCODE) { throw 'Smoke test failed' }
Get-Content scripts/check-invariants.sql -Raw | docker compose exec -T postgres psql -U taskforge -d taskforge -v ON_ERROR_STOP=1
docker compose exec -T rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers
```

Expect “Smoke checks passed” and zero SQL rows. On an otherwise idle default stack expect eight execution consumers, no outstanding deliveries and an empty DLQ. The [RabbitMQ console](http://127.0.0.1:15672) shows the same queues.

**Failure walkthrough.** If a worker crashes after claiming, another consumer may acknowledge a duplicate because PostgreSQL still shows RUNNING. Once the lease expires, management closes that attempt as ABANDONED. Remaining budget permits a new dispatch. A resumed old worker cannot commit a result with its stale token. External work could still overlap.

For physical failures use only the separate [isolated outage procedure](reliability-testing.md#isolated-physical-failures) in `scripts/test-outages.ps1`. The normal demo leaves development services and volumes intact.
