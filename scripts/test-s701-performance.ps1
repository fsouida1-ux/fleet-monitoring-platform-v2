# Bounded S7.01 performance campaign on disposable volumes only.
# Requires the existing project Python environment (kafka-python and psycopg2).
param(
    [ValidateRange(1,65535)][int]$PostgresPort=25471,
    [ValidateRange(1,65535)][int]$KafkaPort=29071,
    [ValidateRange(1,65535)][int]$ConnectPort=28071,
    [ValidateRange(1,5000)][int]$EventsPerStream=1000
)
$ErrorActionPreference='Stop'
$project='fleet-s701-' + [guid]::NewGuid().ToString('N').Substring(0,12)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','--env-file','.env.example','--profile','core','--profile','cdc','--profile','analytics')
$settings=@{
    POSTGRES_DB='fleet_s701'
    POSTGRES_USER='s701_admin'
    POSTGRES_PASSWORD=[guid]::NewGuid().ToString('N')
    POSTGRES_HOST='127.0.0.1'
    POSTGRES_PORT="$PostgresPort"
    KAFKA_BOOTSTRAP_SERVERS="127.0.0.1:$KafkaPort"
    KAFKA_PORT="$KafkaPort"
    CDC_CONNECT_PORT="$ConnectPort"
    CDC_POSTGRES_PASSWORD=[guid]::NewGuid().ToString('N')
    S502_CONNECT_URL="http://127.0.0.1:$ConnectPort"
    FLEET_S701_PROJECT=$project
    S701_COUNT="$EventsPerStream"
    CONSUMER_METRICS_INTERVAL_SECONDS="5"
    LAG_COLLECTION_INTERVAL_SECONDS="5"
    ANALYTICS_SYNC_INTERVAL_SECONDS="5"
    CDC_COLLECTION_INTERVAL_SECONDS="5"
    CDC_MONITORING_ENABLED='false'
    CDC_CONNECT_URL='http://kafka-connect:8083'
    CDC_CONNECTOR_NAME='fleet-orders-cdc-prod'
    CDC_SLOT_NAME='fleet_outbox'
    CDC_OFFSET_FLUSH_INTERVAL_MS='2000'
    TECHNICAL_THRESHOLD_INTERVAL_SECONDS='2'
    TECHNICAL_CDC_DOWN_SECONDS='120'
    TECHNICAL_WAL_LIMIT_BYTES='1000000000'

}
foreach ($key in @('CLICKHOUSE_ADMIN_PASSWORD','CLICKHOUSE_ANALYTICS_PASSWORD','CLICKHOUSE_SYNC_PASSWORD','CLICKHOUSE_BI_PASSWORD')) {
    $settings[$key]=[guid]::NewGuid().ToString('N')
}
$previous=@{}
$started=$false

function D {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker failed (exit $LASTEXITCODE)." }
}
Push-Location (Join-Path $PSScriptRoot '..')
try {
    foreach ($key in $settings.Keys) {
        $previous[$key]=[Environment]::GetEnvironmentVariable($key,'Process')
        [Environment]::SetEnvironmentVariable($key,$settings[$key],'Process')
    }
    Write-Host "`n=== 1. ISOLATED PROJECT: $project ===" -ForegroundColor Cyan
    $previous['PYTHONPATH']=[Environment]::GetEnvironmentVariable('PYTHONPATH','Process')
    [Environment]::SetEnvironmentVariable('PYTHONPATH',(Join-Path (Get-Location).Path 'shared/python'),'Process')
    if (Test-Path 'reporting/performance/s701-report.json') { throw 'Existing report: move it aside before rerunning.' }
    & python -c "import kafka, psycopg2, delivery_shared; print('Python clients ready')"
    if ($LASTEXITCODE -ne 0) { throw 'Activate the existing project .venv.' }
    D @compose config --quiet
    D @compose -f docker-compose.cdc-active.yml config --quiet
    $started=$true
    # Only these services and dependencies; real consumers, no automatic simulator.
    D @compose up -d --build --wait --wait-timeout 240 postgres kafka db-producer kafka-connect clickhouse processing-consumer analytics-consumer
    Write-Host "=== 2. CREATE CDC TOPICS ===" -ForegroundColor Cyan
    $topic='orders-events'
    $topics=@('exec','-T','kafka','/opt/kafka/bin/kafka-topics.sh','--bootstrap-server','kafka:19092')
    D @compose @topics --create --if-not-exists --topic $topic --partitions 3 --replication-factor 1 --config retention.ms=604800000
    D @compose @topics --create --if-not-exists --topic __debezium-heartbeat.fleet-orders-cdc-prod --partitions 1 --replication-factor 1 --config cleanup.policy=compact
    D @compose @topics --create --if-not-exists --topic fleet-orders-cdc-prod.technical.cdc_heartbeat --partitions 1 --replication-factor 1 --config retention.ms=86400000
    $description=(D @compose @topics --describe --topic $topic) -join "`n"
    Write-Host $description
    if ($description -notmatch 'PartitionCount:\s*3\b' -or
        $description -notmatch 'ReplicationFactor:\s*1\b' -or
        $description -notmatch 'retention.ms=604800000\b') {
        throw 'Unexpected qualification topic configuration.'
    }
    Write-Host "=== 3. MEASURE CDC AND GPS CAMPAIGN ===" -ForegroundColor Cyan
    & python tools/simulation/s701_performance.py
    if ($LASTEXITCODE -ne 0) { throw "S7.01 performance acceptance failed (exit $LASTEXITCODE)." }
}
catch {
    if ($started) {
        try {
            $savedPreference=$ErrorActionPreference
            $ErrorActionPreference='Continue'
            & docker @compose ps -a
            # Temporary test credentials only; redact before displaying exceptions.
            $logs=@(& docker @compose logs --tail 60 kafka-connect db-producer cdc-init postgres scheduled-jobs-core processing-consumer analytics-consumer clickhouse 2>&1)
            foreach ($line in $logs) {
                $sanitized=[string]$line
                foreach ($secret in @($settings.POSTGRES_PASSWORD,$settings.CDC_POSTGRES_PASSWORD,$settings.CLICKHOUSE_ADMIN_PASSWORD,$settings.CLICKHOUSE_ANALYTICS_PASSWORD,$settings.CLICKHOUSE_SYNC_PASSWORD,$settings.CLICKHOUSE_BI_PASSWORD)) {
                    $sanitized=$sanitized.Replace($secret,'[REDACTED]')
                }
                Write-Host $sanitized
            }
        } finally { $ErrorActionPreference=$savedPreference }
    }
    throw
}
finally {
    try {
        if ($started) { D @compose down --volumes }
    } finally {
        foreach ($key in $previous.Keys) {
            [Environment]::SetEnvironmentVariable($key,$previous[$key],'Process')
        }
        Pop-Location
    }
}
