# S2.04: historical data, exact replay, real-time regression. Only disposable volumes.
param([int]$PostgresPort=25432,[int]$KafkaPort=29092)
$ErrorActionPreference='Stop'
$project='fleet-s204-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','--env-file','.env.example','--profile','core','--profile','tools')
$settings=@{
    POSTGRES_DB='fleet_s204'; POSTGRES_USER='test_user'; POSTGRES_PASSWORD='smoke-only-not-a-secret'
    POSTGRES_PORT="$PostgresPort"; KAFKA_PORT="$KafkaPort"
    GPS_SIMULATOR_SEED='42'; GPS_INTERVAL_SECONDS='1'; GPS_START_TIME=''; GPS_DURATION_SECONDS='0'; GPS_FAULT_PROBABILITY='0'
    ORDER_SIMULATOR_SEED='42'; OUTBOX_POLL_INTERVAL_SECONDS='2'; METRICS_INTERVAL_SECONDS='5'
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
    D @compose up -d --build --wait --wait-timeout 180 postgres kafka kafka-init db-producer processing-consumer metrics-aggregator scheduled-jobs-core
    D @compose build historical-generator fault-injector
    $end=[DateTimeOffset]::UtcNow.AddDays(-1)
    $start=$end.AddDays(-1)
    Write-Host '=== 2. HISTORICAL GENERATION ==='
    D @compose run --rm --no-deps -T historical-generator --apply --label S204 --seed 42 --start ($start.ToString('o')) --end ($end.ToString('o')) --orders 60 --drivers 3 --gps-interval 3600 --gps-fault-probability 0
    Write-Host '=== 3. BASELINE AND DRAIN ==='
    $output=@(D @compose run --rm --no-deps -T --entrypoint python historical-generator acceptance.py)
    $output | Write-Host
    $baselineLine=@($output | Where-Object { $_ -match '^BASELINE=' })
    $orderLine=@($output | Where-Object { $_ -match '^REPLAY_ORDER=' })
    if ($baselineLine.Count -ne 1 -or $orderLine.Count -ne 1) { throw 'Baseline missing' }
    $baseline=$baselineLine[0].Substring(9)
    $oid=$orderLine[0].Substring(13)
    Write-Host '=== 4. REPLAY ORIGINAL RECORDS ==='
    foreach ($mode in @('duplicate','delay','reorder')) {
        D @compose run --rm --no-deps -T fault-injector --apply --order-id $oid --mode $mode --limit 5 --delay-seconds 2
    }
    D @compose run --rm --no-deps -T --entrypoint python historical-generator acceptance.py --baseline $baseline
    Write-Host '=== 5. REAL-TIME REGRESSION (faults disabled) ==='
    D @compose up -d --build --no-deps order-simulator gps-simulator
    Start-Sleep -Seconds 25
    D @compose stop order-simulator gps-simulator
    D @compose run --rm --no-deps -T --entrypoint python historical-generator acceptance.py --live
    Write-Host '=== 6. CLEAN SHUTDOWN ==='
    D @compose stop processing-consumer db-producer metrics-aggregator scheduled-jobs-core
    foreach ($service in @('order-simulator','gps-simulator','processing-consumer','db-producer','metrics-aggregator','scheduled-jobs-core')) {
        $id=(D @compose ps -a -q $service)
        if (-not $id) { throw "Missing container: $service" }
        $state=(D inspect --format '{{.State.Status}}|{{.State.ExitCode}}|{{.RestartCount}}' $id)
        Write-Host "${service}: $state"
        if ($state -ne 'exited|0|0') { throw "Unexpected shutdown: $service" }
    }
    Write-Host 'S2.04 SMOKE PASSED' -ForegroundColor Green
}
catch {
    Write-Host '=== FAILURE DIAGNOSTICS (before cleanup) ===' -ForegroundColor Red
    if ($started) {
        & docker @compose exec -T postgres psql -X -U test_user -d fleet_s204 -c "SELECT topic,reason,count(*) FROM invalid_events GROUP BY topic,reason ORDER BY topic,reason;" -c "SELECT event_id,reason,raw_payload FROM invalid_events ORDER BY id LIMIT 30;"
        & docker @compose logs --tail 60 order-simulator gps-simulator processing-consumer db-producer metrics-aggregator scheduled-jobs-core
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
