$ErrorActionPreference = 'Stop'
$project = 'tfoutage' + [guid]::NewGuid().ToString('N')
$files = @('-p', $project, '-f', "$PSScriptRoot/../docker-compose.yml", '-f', "$PSScriptRoot/outages.yml")
function Invoke-Stack {
    docker compose @files @args
    if ($LASTEXITCODE) { throw "Compose failed in $project" }
}

function Read-Sql([string]$Query) {
    Invoke-Stack exec -T postgres psql -U $dbUser -d $dbName -Atq -v ON_ERROR_STOP=1 -c $Query
}

function Wait-Check($Label, [scriptblock]$Check) {
    $until = [DateTime]::UtcNow.AddSeconds(100)
    do {
        if (& $Check) { Write-Host "Verified $Label"; return }
        Start-Sleep -Seconds 1
    } while ([DateTime]::UtcNow -lt $until)
    throw "Timed out waiting for $Label"
}

function New-Probe($Duration, $Delay, $Key) {
    $body = @{type='DEMO_TASK'; maxAttempts=2; payload=@{durationMs=$Duration}
        scheduledAt=[DateTime]::UtcNow.AddSeconds($Delay).ToString('o')}
    (Invoke-RestMethod $jobs -Method Post -TimeoutSec 12 -Headers @{'Idempotency-Key'=$Key} `
        -ContentType 'application/json' -Body (ConvertTo-Json $body)).id
}

function Invoke-Broker($Path, $Body) {
    Invoke-RestMethod "$broker/api/$Path" -Method Post -Headers $auth -TimeoutSec 10 `
        -ContentType 'application/json' -Body (ConvertTo-Json $Body -Depth 5 -Compress)
}

Write-Host "Disposable project $project"
try {
    Invoke-Stack up -d --no-build --wait --wait-timeout 200
    $jobs = 'http://' + (Invoke-Stack port job-management-service 8080) + '/api/v1/jobs'
    $dbUser = Invoke-Stack exec -T postgres printenv POSTGRES_USER
    $dbName = Invoke-Stack exec -T postgres printenv POSTGRES_DB
    $id = New-Probe 10000 0 ([guid]::NewGuid())
    Wait-Check "$id running" {
        (Read-Sql "select count(*) from jobs j join job_execution_attempts a on a.job_id=j.id where j.id='$id' and j.status='RUNNING' and a.status='RUNNING' and a.lease_token=j.lease_token") -eq '1'
    }
    $key = [guid]::NewGuid()
    try {
        Invoke-Stack stop -t 3 postgres
        try {
            $null = New-Probe 0 0 $key
            throw 'Submission unexpectedly succeeded'
        } catch {
            if ([int]$_.Exception.Response.StatusCode -ne 500) { throw }
            Write-Host 'Submission HTTP 500'
        }
        Start-Sleep -Seconds 14
        $logs = (Invoke-Stack logs worker-service) -join "`n"
        if ($logs -notmatch 'Lease renewal uncertain' -or $logs -notmatch 'Execution state uncertain, requeueing' -or
            $logs -match 'Completion committed') { throw 'Missing database failure evidence' }
        $queues = Invoke-Stack exec -T rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged
        $queues | Out-Host
        if (!($queues -match 'execute\.queue\s+(0\s+1|1\s+0)$')) { throw 'Delivery lost during outage' }
    } finally {
        Invoke-Stack start postgres
    }
    Wait-Check 'abandoned then succeeded' {
        try { $state = Invoke-RestMethod "$jobs/$id" -TimeoutSec 8 } catch { return $false }
        $state.status -eq 'SUCCEEDED' -and $state.attemptCount -eq 2 -and
            (Read-Sql "select string_agg(status,',' order by attempt_number) from job_execution_attempts where job_id='$id'") -eq 'ABANDONED,SUCCEEDED'
    }
    if ((Read-Sql "select count(*) from jobs where idempotency_key='$key'") -ne '0') { throw 'Unexpected insert' }

    $id = New-Probe 50 10 ([guid]::NewGuid())
    try {
        Invoke-Stack stop -t 4 rabbitmq
        Wait-Check "$id durable pending publication with zero claims" {
            (Read-Sql "select count(*) from jobs j join outbox_events e on e.job_id=j.id where j.id='$id' and j.status='QUEUED' and j.attempt_count=0 and e.status='PENDING' and e.publish_attempts>0 and e.last_error='BROKER_FAILURE'") -eq '1'
        }
    } finally {
        Invoke-Stack start rabbitmq
    }
    Wait-Check 'publication after restart and single success' {
        (Read-Sql "select count(*) from jobs j join outbox_events e on e.job_id=j.id where j.id='$id' and j.status='SUCCEEDED' and j.attempt_count=1 and e.status='PUBLISHED' and e.publish_attempts>=2") -eq '1'
    }
    Invoke-Stack stop -t 15 worker-service
    # Model a lost publication record after commit, only on this disposable job.
    Read-Sql "update outbox_events set status='PUBLISHING',published_at=null,claim_token=gen_random_uuid(),claim_expires_at=now()-interval '1 second' where job_id='$id'"
    Wait-Check 'relay replay' {
        (Read-Sql "select status from outbox_events where job_id='$id'") -eq 'PUBLISHED'
    }
    $broker = 'http://' + (Invoke-Stack port rabbitmq 15672)
    $user = Invoke-Stack exec -T rabbitmq printenv RABBITMQ_DEFAULT_USER
    $pass = Invoke-Stack exec -T rabbitmq printenv RABBITMQ_DEFAULT_PASS
    $auth = @{Authorization='Basic ' + [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes("$user`:$pass"))}
    $get = @{count=1; ackmode='ack_requeue_true'; encoding='auto'; truncate=4096}
    $message = Invoke-Broker 'queues/%2F/taskforge.jobs.execute.queue/get' $get
    if (($message[0].payload | ConvertFrom-Json).jobId -ne $id) { throw 'Wrong replay' }
    $bad = Invoke-Broker 'exchanges/%2F/taskforge.jobs.exchange/publish' @{
        properties=@{}; routing_key='job.execute'; payload='{}'; payload_encoding='string'
    }
    if (!$bad.routed) { throw 'Invalid probe not routed' }
    Invoke-Stack start worker-service
    Wait-Check 'replay skipped and invalid probe dead-lettered' {
        $lines = Invoke-Stack exec -T rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged
        ($lines -match 'execute\.queue\s+0\s+0$') -and ($lines -match 'jobs\.dlq\s+1\s+0$') -and
            ((Invoke-Stack logs worker-service) -match 'Skipped dispatch' -match $id)
    }
    if ((Read-Sql "select attempt_count from jobs where id='$id' and status='SUCCEEDED'") -ne '1') { throw 'Replay claimed' }
    $violations = Read-Sql (Get-Content "$PSScriptRoot/check-invariants.sql" -Raw)
    if ($violations) { throw "Invariant violations $violations" }
    Write-Host 'Outage checks passed'
} finally {
    Invoke-Stack down -v -t 10
}
