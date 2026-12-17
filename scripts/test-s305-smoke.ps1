# S3.05 scheduler acceptance: real offset lag and operational jobs.
param([int]$PostgresPort=25436,[int]$KafkaPort=29096)
$ErrorActionPreference='Stop'
$project='fleet-s305-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','--env-file','.env.example','--profile','core','--profile','tools')
$settings=@{
    POSTGRES_DB='fleet_s305'; POSTGRES_USER='test_user'; POSTGRES_PASSWORD='smoke-only-not-a-secret'
    POSTGRES_PORT="$PostgresPort"; KAFKA_PORT="$KafkaPort"
    CONSUMER_RETRY_DELAYS_SECONDS='1,2,4'; CONSUMER_RETRY_JITTER_RATIO='0'
    CONSUMER_INFRA_INITIAL_SECONDS='2'; CONSUMER_INFRA_MAX_SECONDS='4'
    CONSUMER_METRICS_INTERVAL_SECONDS='2'
    ALERT_SCAN_INTERVAL_SECONDS='2'; LAG_COLLECTION_INTERVAL_SECONDS='2'; CDC_COLLECTION_INTERVAL_SECONDS='2'
    TECHNICAL_THRESHOLD_INTERVAL_SECONDS='2'; TECHNICAL_LAG_LIMIT='2'; TECHNICAL_LAG_DURATION_SECONDS='4'
}
$previous=@{}
$started=$false
function D {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker command failed: $LASTEXITCODE" }
}
Push-Location (Join-Path $PSScriptRoot '..')
try {
    foreach ($key in $settings.Keys) {
        $previous[$key]=[Environment]::GetEnvironmentVariable($key,'Process')
        [Environment]::SetEnvironmentVariable($key,$settings[$key],'Process')
    }
    Write-Host "=== 1. ISOLATED PROJECT: $project ==="
    D @compose config --quiet
    $started=$true
    D @compose up -d --build --wait --wait-timeout 180 postgres kafka kafka-init processing-consumer scheduled-jobs-core
    D @compose build historical-generator
    Write-Host '=== 2. BASELINE AND LAG WITH CONSUMER STOPPED ==='
    D @compose run --rm --no-deps -T --entrypoint python historical-generator scheduled_jobs_acceptance.py --isolated --phase bootstrap
    D @compose stop processing-consumer
    D @compose run --rm --no-deps -T --entrypoint python historical-generator scheduled_jobs_acceptance.py --isolated --phase backlog
    Write-Host '=== 3. RESUME AND CHECK METRICS ==='
    D @compose up -d --no-deps --wait --wait-timeout 120 processing-consumer
    D @compose run --rm --no-deps -T --entrypoint python historical-generator scheduled_jobs_acceptance.py --isolated --phase drained
    Write-Host '=== 4. COOPERATIVE SHUTDOWN ==='
    D @compose stop processing-consumer scheduled-jobs-core
    foreach ($service in @('processing-consumer','scheduled-jobs-core')) {
        $id=(D @compose ps -a -q $service)
        $state=(D inspect --format '{{.State.Status}}|{{.State.ExitCode}}|{{.RestartCount}}' $id)
        Write-Host "${service}: $state"
        if ($state -ne 'exited|0|0') { throw "Unexpected shutdown or restart: $service" }
    }
    Write-Host 'S3.05 SCHEDULER SMOKE PASSED' -ForegroundColor Green
}
catch {
    if ($started) {
        & docker @compose logs --tail 160 processing-consumer scheduled-jobs-core postgres
        & docker @compose ps -a
    }
    throw
}
finally {
    try {
        if ($started) { D @compose down --volumes }
    }
    finally {
        foreach ($key in $previous.Keys) {
            [Environment]::SetEnvironmentVariable($key,$previous[$key],'Process')
        }
        Pop-Location
    }
}
