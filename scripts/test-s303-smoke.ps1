# S3.03 acceptance: actual Kafka partition backpressure and rebalance.
param([int]$PostgresPort=25434,[int]$KafkaPort=29094)
$ErrorActionPreference='Stop'
$project='fleet-s303-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','--env-file','.env.example','--profile','core','--profile','tools')
$settings=@{
    POSTGRES_DB='fleet_s303'; POSTGRES_USER='test_user'; POSTGRES_PASSWORD='smoke-only-not-a-secret'
    POSTGRES_PORT="$PostgresPort"; KAFKA_PORT="$KafkaPort"
    CONSUMER_RETRY_DELAYS_SECONDS='1,2,4'; CONSUMER_RETRY_JITTER_RATIO='0'
    CONSUMER_INFRA_INITIAL_SECONDS='2'; CONSUMER_INFRA_MAX_SECONDS='4'
    # Real advisory-lock barrier must survive the join/rebalance of member 2.
    CONSUMER_DB_LOCK_TIMEOUT_MS='60000'; CONSUMER_DB_STATEMENT_TIMEOUT_MS='60000'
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
    D @compose up -d --build --wait --wait-timeout 180 postgres kafka kafka-init processing-consumer
    D @compose build historical-generator
    Write-Host '=== 2. PARTITION BACKPRESSURE AND IN-FLIGHT REBALANCE ==='
    D @compose run --rm --no-deps -T --entrypoint python historical-generator reliable_consumer_acceptance.py --isolated
    Write-Host '=== 3. COOPERATIVE SHUTDOWN ==='
    D @compose stop processing-consumer
    $id=(D @compose ps -a -q processing-consumer)
    $state=(D inspect --format '{{.State.Status}}|{{.State.ExitCode}}|{{.RestartCount}}' $id)
    Write-Host "processing-consumer: $state"
    if ($state -ne 'exited|0|0') { throw 'Unexpected consumer shutdown or restart' }
    Write-Host 'S3.03 SMOKE PASSED' -ForegroundColor Green
}
catch {
    if ($started) {
        & docker @compose logs --tail 160 processing-consumer postgres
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
