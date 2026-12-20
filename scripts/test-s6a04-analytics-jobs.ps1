# Disposable automatic analytics scheduler acceptance.
param([int]$PostgresPort=25459, [int]$KafkaPort=29105)
$ErrorActionPreference='Stop'
$project='fleet-s6a04-jobs-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','-f','tools/simulation/s6a04-jobs.compose.override.yml',
    '--env-file','.env.example','--profile','core','--profile','analytics')
$settings=@{
    POSTGRES_DB='fleet_s6a04_jobs'; POSTGRES_USER='test_user'; POSTGRES_PASSWORD='smoke-only-not-a-secret'
    POSTGRES_PORT="$PostgresPort"; KAFKA_PORT="$KafkaPort"
    ANALYTICS_SYNC_INTERVAL_SECONDS='3'; ANALYTICS_DIMENSIONS_INTERVAL_SECONDS='5'
    ANALYTICS_MARTS_INTERVAL_SECONDS='5'; ANALYTICS_GPS_LATE_INTERVAL_SECONDS='10'
    ANALYTICS_RECONCILIATION_INTERVAL_SECONDS='10'; LAG_COLLECTION_INTERVAL_SECONDS='3'
    TECHNICAL_THRESHOLD_INTERVAL_SECONDS='3'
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
    D @compose up -d --wait --wait-timeout 180 postgres kafka clickhouse
    D @compose run --rm --no-deps -T kafka-init
    D @compose build scheduled-jobs-analytics jobs-probe
    D @compose up -d scheduled-jobs-analytics
    $schemaId=(D @compose ps -a -q clickhouse-schema)
    $schemaStatus=(D inspect --format '{{.State.Status}}|{{.State.ExitCode}}' $schemaId)
    if ($schemaStatus -ne 'exited|0') { throw 'ClickHouse schema migration failed' }
    Write-Host '=== 2. AUTOMATIC ANALYTICS, LOCK AND RECONCILIATION ==='
    D @compose run --rm --no-deps -T jobs-probe
    Write-Host '=== 3. COOPERATIVE SHUTDOWN ==='
    D @compose stop scheduled-jobs-analytics
    $id=D @compose ps -aq scheduled-jobs-analytics
    $status=D inspect --format '{{.State.Status}}|{{.State.ExitCode}}|{{.RestartCount}}' $id
    Write-Host "scheduled-jobs-analytics: $status"
    if ($status -ne 'exited|0|0') { throw 'Scheduler shutdown failed' }
    Write-Host '=== 4. ON-DEMAND FULL GPS REBUILD ==='
    D @compose run --rm --no-deps -T scheduled-jobs-analytics python main.py --rebuild-gps-all
    D @compose run --rm --no-deps -T jobs-probe verify-full
    Write-Host 'S6a.04 ANALYTICS JOBS PASSED' -ForegroundColor Green
}
catch {
    if ($started) {
        & docker @compose logs --tail 100 scheduled-jobs-analytics clickhouse-schema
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
