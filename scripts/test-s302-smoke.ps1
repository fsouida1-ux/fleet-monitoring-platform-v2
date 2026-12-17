# S3.02: real Kafka, PostgreSQL, terminal errors, and infrastructure outage.
param([int]$PostgresPort=25433,[int]$KafkaPort=29093)
$ErrorActionPreference='Stop'
$project='fleet-s302-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','--env-file','.env.example','--profile','core','--profile','tools')
$settings=@{
    POSTGRES_DB='fleet_s302'; POSTGRES_USER='test_user'; POSTGRES_PASSWORD='smoke-only-not-a-secret'
    POSTGRES_PORT="$PostgresPort"; KAFKA_PORT="$KafkaPort"
    CONSUMER_RETRY_DELAYS_SECONDS='1,2,4'; CONSUMER_RETRY_JITTER_RATIO='0'
    CONSUMER_INFRA_INITIAL_SECONDS='1'; CONSUMER_INFRA_MAX_SECONDS='8'
    CONSUMER_METRICS_INTERVAL_SECONDS='2'
    CONSUMER_DB_LOCK_TIMEOUT_MS='2000'; CONSUMER_DB_STATEMENT_TIMEOUT_MS='10000'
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
    Write-Host '=== 2. PERMANENT, RETRY_EXHAUSTED, BUSINESS QUARANTINE ==='
    D @compose run --rm --no-deps -T --entrypoint python historical-generator dlq_acceptance.py nominal --isolated
    Write-Host '=== 3. POSTGRESQL OUTAGE, NO COMMIT ==='
    D @compose stop postgres
    D @compose run --rm --no-deps -T --entrypoint python historical-generator dlq_acceptance.py send-outage --isolated
    Write-Host '=== 4. RECOVERY ==='
    D @compose up -d --wait --wait-timeout 180 postgres
    D @compose run --rm --no-deps -T --entrypoint python historical-generator dlq_acceptance.py verify-outage --isolated
    Write-Host '=== 5. DISPOSABLE DLQ OUTAGE ==='
    # Delete ONLY the test project's GPS DLQ, after proving its initial content.
    D @compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --delete --topic gps-events-dlq-ops
    $deadline=(Get-Date).AddSeconds(30)
    do {
        $topics=@(D @compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list)
        if ($topics -notcontains 'gps-events-dlq-ops') { break }
        if ((Get-Date) -gt $deadline) { throw 'DLQ deletion not confirmed' }
        Start-Sleep -Seconds 1
    } while ($true)
    D @compose run --rm --no-deps -T --entrypoint python historical-generator dlq_acceptance.py send-dlq-outage --isolated
    D @compose run --rm --no-deps -T kafka-init
    D @compose run --rm --no-deps -T --entrypoint python historical-generator dlq_acceptance.py verify-dlq-outage --isolated

    Write-Host '=== 6. COOPERATIVE SHUTDOWN ==='
    D @compose stop processing-consumer
    $id=(D @compose ps -a -q processing-consumer)
    $state=(D inspect --format '{{.State.Status}}|{{.State.ExitCode}}|{{.RestartCount}}' $id)
    Write-Host "processing-consumer: $state"
    if ($state -ne 'exited|0|0') { throw 'Unexpected consumer shutdown or restart' }
    Write-Host 'S3.02 SMOKE PASSED' -ForegroundColor Green
}
catch {
    if ($started) {
        & docker @compose logs --tail 100 processing-consumer postgres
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
