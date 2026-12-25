param([string]$BaseUrl = 'http://127.0.0.1:8080')
$ErrorActionPreference = 'Stop'
$jobs = "$BaseUrl/api/v1/jobs"

function Assert-Smoke($Condition, $Message) {
    if (!$Condition) { throw $Message }
}

function Submit-SmokeJob($Body, $Key = [guid]::NewGuid().ToString()) {
    Invoke-RestMethod $jobs -Method Post -ContentType 'application/json' -TimeoutSec 10 `
        -Headers @{'Idempotency-Key'=$Key} -Body (ConvertTo-Json $Body -Depth 8 -Compress)
}

function Test-SmokeJob($Job, $Expected, $History) {
    $url = "$jobs/$($Job.id)"
    $deadline = [DateTime]::UtcNow.AddSeconds(90)
    do {
        $state = Invoke-RestMethod $url -TimeoutSec 10
        if ($state.status -in 'SUCCEEDED','FAILED','CANCELLED') { break }
        Start-Sleep -Milliseconds 400
    } while ([DateTime]::UtcNow -lt $deadline)
    Assert-Smoke ($state.status -eq $Expected) "$url expected $Expected, got $($state.status)"
    $attempts = Invoke-RestMethod "$url/attempts" -TimeoutSec 10
    Assert-Smoke ($state.attemptCount -eq $History.Count -and $attempts.Count -eq $History.Count) "$url count"
    for ($i=0; $i -lt $History.Count; $i++) {
        $a = $attempts[$i]
        Assert-Smoke ($a.status -eq $History[$i] -and $a.attemptNumber -eq ($i+1) -and $a.finishedAt) "$url history"
    }
    Write-Host "$($Job.id) $Expected $History"
    return $state
}

Assert-Smoke ((Invoke-RestMethod "$BaseUrl/actuator/health" -TimeoutSec 10).status -eq 'UP') 'Management unhealthy'
$key = [guid]::NewGuid().ToString()
$demo = @{type='DEMO_TASK'; payload=@{durationMs=50}}
$first = Submit-SmokeJob $demo $key
Assert-Smoke ((Submit-SmokeJob $demo $key).id -eq $first.id) 'Idempotency failed'
$null = Test-SmokeJob $first SUCCEEDED @('SUCCEEDED')

$demo.scheduledAt = [DateTime]::UtcNow.AddSeconds(6).ToString('o')
$future = Submit-SmokeJob $demo
Assert-Smoke ($future.status -eq 'PENDING') 'Schedule was not pending'
$null = Test-SmokeJob $future SUCCEEDED @('SUCCEEDED')
$history = Invoke-RestMethod "$jobs/$($future.id)/attempts" -TimeoutSec 10
Assert-Smoke ([DateTimeOffset]$history[0].startedAt -ge [DateTimeOffset]$future.scheduledAt) 'Early execution'

$report = Submit-SmokeJob @{type='REPORT_GENERATION'; payload=@{records=@(@{amount=0.1},@{amount=0.2})}}
$result = (Test-SmokeJob $report SUCCEEDED @('SUCCEEDED')).result
Assert-Smoke ($result.sum -eq 0.3 -and $result.recordCount -eq 2) 'Report mismatch'
$validation = Submit-SmokeJob @{type='DATA_VALIDATION'; payload=@{records=@(@{id=''; amount=-1})}}
$result = (Test-SmokeJob $validation SUCCEEDED @('SUCCEEDED')).result
Assert-Smoke ($result.invalid -eq 1 -and $result.findings.Count -eq 2) 'Findings mismatch'

$demo.Remove('scheduledAt')
$demo.maxAttempts = 2
$demo.payload.failUntilAttempt = 1
$null = Test-SmokeJob (Submit-SmokeJob $demo) SUCCEEDED @('FAILED','SUCCEEDED')
$demo.payload.failUntilAttempt = 2
$null = Test-SmokeJob (Submit-SmokeJob $demo) FAILED @('FAILED','FAILED')
$demo.scheduledAt = [DateTime]::UtcNow.AddMinutes(5).ToString('o')
$cancel = Submit-SmokeJob $demo
$null = Invoke-RestMethod "$jobs/$($cancel.id)/cancel" -Method Post -TimeoutSec 10
$null = Test-SmokeJob $cancel CANCELLED @()
Write-Host 'Smoke checks passed'
