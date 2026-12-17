# S3.04 acceptance: real GPS consumer and operational alert scans.
param([int]$PostgresPort=25435,[int]$KafkaPort=29095)
$ErrorActionPreference='Stop'
$project='fleet-s304-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','--env-file','.env.example','--profile','core','--profile','tools')
$settings=@{
    POSTGRES_DB='fleet_s304'; POSTGRES_USER='test_user'; POSTGRES_PASSWORD='smoke-only-not-a-secret'
    POSTGRES_PORT="$PostgresPort"; KAFKA_PORT="$KafkaPort"
    CONSUMER_RETRY_DELAYS_SECONDS='1,2,4'; CONSUMER_RETRY_JITTER_RATIO='0'
    CONSUMER_INFRA_INITIAL_SECONDS='2'; CONSUMER_INFRA_MAX_SECONDS='4'
    METRICS_INTERVAL_SECONDS='2'; ALERT_SCAN_INTERVAL_SECONDS='2'; DRIVER_INACTIVE_MINUTES='5'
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
    D @compose up -d --build --wait --wait-timeout 180 postgres kafka kafka-init processing-consumer metrics-aggregator scheduled-jobs-core
    D @compose build historical-generator
    Write-Host '=== 2. GPS EPISODES, INACTIVITY, DEADLINES AND EXPIRATION ==='
    D @compose run --rm --no-deps -T --entrypoint python historical-generator operational_alerts_acceptance.py --isolated
    Write-Host '=== 3. COOPERATIVE SHUTDOWN ==='
    D @compose stop processing-consumer metrics-aggregator scheduled-jobs-core
    foreach ($service in @('processing-consumer','metrics-aggregator','scheduled-jobs-core')) {
        $id=(D @compose ps -a -q $service)
        $state=(D inspect --format '{{.State.Status}}|{{.State.ExitCode}}|{{.RestartCount}}' $id)
        Write-Host "${service}: $state"
        if ($state -ne 'exited|0|0') { throw "Unexpected shutdown or restart: $service" }
    }
    Write-Host 'S3.04 SMOKE PASSED' -ForegroundColor Green
}
catch {
    if ($started) {
        & docker @compose logs --tail 160 processing-consumer metrics-aggregator scheduled-jobs-core postgres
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
