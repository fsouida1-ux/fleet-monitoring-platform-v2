# S4.02 smoke: isolated stack and volumes, no production simulator.
param([int]$PostgresPort=25442,[int]$KafkaPort=29042)
$ErrorActionPreference='Stop'
$project='fleet-s402-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','-f','tools/simulation/s402-compose.override.yml',
    '--env-file','.env.example','--profile','core','--profile','analytics')
$settings=@{
    POSTGRES_DB='fleet_s402'; POSTGRES_USER='test_user'; POSTGRES_PASSWORD='smoke-only-not-a-secret'
    POSTGRES_PORT="$PostgresPort"; KAFKA_PORT="$KafkaPort"
    CONSUMER_METRICS_INTERVAL_SECONDS='2'
    CONSUMER_RETRY_DELAYS_SECONDS='1,2,4'; CONSUMER_RETRY_JITTER_RATIO='0'
    ANALYTICS_BATCH_MAX_RECORDS='100'; ANALYTICS_BATCH_MAX_AGE_SECONDS='1'
}
foreach ($name in @('CLICKHOUSE_ADMIN_PASSWORD','CLICKHOUSE_ANALYTICS_PASSWORD','CLICKHOUSE_SYNC_PASSWORD','CLICKHOUSE_BI_PASSWORD')) {
    $settings[$name]=[guid]::NewGuid().ToString('N')
}
$previous=@{}
$started=$false
function D {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker command failed: exit $LASTEXITCODE" }
}
Push-Location (Join-Path $PSScriptRoot '..')
try {
    foreach ($name in $settings.Keys) {
        $previous[$name]=[Environment]::GetEnvironmentVariable($name,'Process')
        [Environment]::SetEnvironmentVariable($name,$settings[$name],'Process')
    }
    Write-Host "=== 1. ISOLATED PROJECT: $project ==="
    D @compose config --quiet
    $started=$true
    D @compose up -d --build --wait --wait-timeout 180 postgres kafka kafka-init processing-consumer clickhouse
    D @compose build analytics-probe
    Write-Host '=== 2. OPERATIONAL GROUP WITHOUT ANALYTICS ==='
    D @compose run --rm --no-deps -T analytics-probe seed
    Write-Host '=== 3. ANALYTICAL CATCH-UP, REPLAY, DLQ AND METRICS ==='
    D @compose up -d --build --wait --wait-timeout 180 analytics-consumer
    D @compose run --rm --no-deps -T analytics-probe verify
    Write-Host '=== 4. COOPERATIVE SHUTDOWN ==='
    D @compose stop analytics-consumer processing-consumer
    foreach ($service in @('analytics-consumer','processing-consumer')) {
        $id=(D @compose ps -a -q $service)
        $state=(D inspect --format '{{.State.Status}}|{{.State.ExitCode}}|{{.RestartCount}}' $id)
        Write-Host "${service}: $state"
        if ($state -ne 'exited|0|0') { throw "Unexpected shutdown or restart: $service" }
    }
    Write-Host 'S4.02 SMOKE PASSED' -ForegroundColor Green
}
catch {
    if ($started) {
        & docker @compose logs --tail 160 processing-consumer analytics-consumer clickhouse
        & docker @compose ps -a
    }
    throw
}
finally {
    try {
        if ($started) { D @compose down --volumes }
    }
    finally {
        foreach ($name in $previous.Keys) {
            [Environment]::SetEnvironmentVariable($name,$previous[$name],'Process')
        }
        Pop-Location
    }
}
