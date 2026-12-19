# Disposable qualification only. Compatible Windows PowerShell 5.1 / PowerShell 7.
param(
    [ValidateRange(1,65535)][int]$PostgresPort=25451,
    [ValidateRange(1,65535)][int]$KafkaPort=29051,
    [ValidateRange(1,65535)][int]$ConnectPort=28051
)
$ErrorActionPreference='Stop'
$project='fleet-s501-' + [guid]::NewGuid().ToString('N').Substring(0,12)
$core=@('compose','-p',$project,'-f','docker-compose.yml','--env-file','.env.example','--profile','core')
$cdc=$core + @('--profile','cdc')
$settings=@{
    POSTGRES_DB='fleet_s501'
    POSTGRES_USER='s501_admin'
    POSTGRES_PASSWORD=[guid]::NewGuid().ToString('N')
    POSTGRES_PORT="$PostgresPort"
    KAFKA_PORT="$KafkaPort"
    CDC_CONNECT_PORT="$ConnectPort"
    CDC_POSTGRES_PASSWORD=[guid]::NewGuid().ToString('N')
}
$previous=@{}
$started=$false
$baseUrl="http://127.0.0.1:$ConnectPort"
function D {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker failed (exit $LASTEXITCODE)." }
}
function Assert-True([bool]$Condition,[string]$Description) {
    if (-not $Condition) { throw "[FAIL] $Description" }
    Write-Host "[PASS] $Description" -ForegroundColor Green
}
Push-Location (Join-Path $PSScriptRoot '..')
try {
    foreach ($key in $settings.Keys) {
        $previous[$key]=[Environment]::GetEnvironmentVariable($key,'Process')
        [Environment]::SetEnvironmentVariable($key,$settings[$key],'Process')
    }
    Write-Host "`n=== 1. ISOLATED PROJECT: $project ===" -ForegroundColor Cyan
    D @core config --quiet
    D @cdc config --quiet
    $coreServices=@(D @core config --services)
    $cdcServices=@(D @cdc config --services)
    Assert-True (-not ($coreServices -contains 'cdc-init') -and -not ($coreServices -contains 'kafka-connect') -and ($coreServices -contains 'db-producer')) 'Core profile unchanged; db-producer remains active when core is started.'
    Assert-True (-not (Compare-Object (($coreServices + @('cdc-init','kafka-connect')) | Sort-Object) ($cdcServices | Sort-Object))) 'CDC adds exactly two services.'
    # Pin the exact image pulled during the first qualification attempt.
    $image='quay.io/debezium/connect:3.0.1.Final@sha256:047b19fa7ab3ba4a89bef828975f6a33123a61785a551a6d360cda13e27853a2'
    D pull $image
    $digestJson=D image inspect --format '{{json .RepoDigests}}' $image
    Write-Host $digestJson
    $repoDigests=$digestJson | ConvertFrom-Json
    Assert-True ($repoDigests -contains 'quay.io/debezium/connect@sha256:047b19fa7ab3ba4a89bef828975f6a33123a61785a551a6d360cda13e27853a2') 'Exact candidate image digest confirmed.'

    Write-Host "`n=== 2. FRESH DB WITHOUT CDC ===" -ForegroundColor Cyan
    $started=$true
    D @core up -d --wait --wait-timeout 180 postgres
    $psql=@('exec','-T','postgres','psql','-X','-U',$settings.POSTGRES_USER,'-d',$settings.POSTGRES_DB,'-v','ON_ERROR_STOP=1','-At')
    $before=D @core @psql -c "SELECT count(*)::text || ':' || count(*) FILTER (WHERE published)::text || ':' || md5(string_agg(id::text || payload::text || published::text, ',' ORDER BY id)) FROM public.outbox_events"
    $noCdc=D @core @psql -c "SELECT (NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='fleet_cdc') AND NOT EXISTS (SELECT 1 FROM pg_replication_slots) AND NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname='fleet_outbox_pub'))::text"
    Assert-True ($noCdc -eq 'true') 'Core alone creates no CDC role, publication or slot.'
    $wal=D @core @psql -c 'SHOW wal_level'
    Assert-True ($wal -eq 'logical') 'PostgreSQL WAL level logical.'

    Write-Host "`n=== 3. PROVISION EXISTING V2 DB AND START CONNECT ===" -ForegroundColor Cyan
    D @cdc up -d --wait --wait-timeout 240 kafka-connect
    D @cdc run --rm --no-deps -T cdc-init
    D @cdc run --rm --no-deps -T --entrypoint /bin/sh cdc-init /opt/fleet-cdc/probe-postgres.sh
    $after=D @core @psql -c "SELECT count(*)::text || ':' || count(*) FILTER (WHERE published)::text || ':' || md5(string_agg(id::text || payload::text || published::text, ',' ORDER BY id)) FROM public.outbox_events"
    Assert-True ($before -eq $after -and $null -ne $before) 'Outbox rows, payload identities and published unchanged after provisioning twice.'
    $publication=D @core @psql -c "SELECT (pubinsert AND NOT pubupdate AND NOT pubdelete AND NOT pubtruncate AND NOT puballtables)::text FROM pg_publication WHERE pubname='fleet_outbox_pub'"
    Assert-True ($publication -eq 'true') 'Insert-only publication.'
    $slotCount=D @core @psql -c 'SELECT count(*) FROM pg_replication_slots'
    Assert-True ($slotCount -eq '0') 'Temporary slot removed on disconnect; no persistent slot.'

    Write-Host "`n=== 4. CONNECT WORKER AND INTERNAL TOPICS ===" -ForegroundColor Cyan
    $root=Invoke-RestMethod -Uri "$baseUrl/" -TimeoutSec 15
    Write-Host "Kafka Connect runtime version: $($root.version)"
    # REST reported 3.9.0 from this exact image on the first run.
    # Do not confuse Connect runtime with the unchanged Kafka 3.8.0 broker.
    Assert-True ($root.version -eq '3.9.0') 'Observed Kafka Connect runtime version 3.9.0.'
    $plugins=Invoke-RestMethod -Uri "$baseUrl/connector-plugins" -TimeoutSec 15
    $pg=@($plugins | Where-Object { $_.class -eq 'io.debezium.connector.postgresql.PostgresConnector' })
    Assert-True ($pg.Count -eq 1 -and $pg[0].version -eq '3.0.1.Final') 'PostgreSQL connector 3.0.1.Final loaded.'
    foreach ($topic in @('fleet-cdc-connect-configs','fleet-cdc-connect-offsets','fleet-cdc-connect-status')) {
        $desc=(D @cdc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --describe --topic $topic) -join "`n"
        Write-Host $desc
        Assert-True ($desc -match 'ReplicationFactor:\s*1\b' -and $desc -match 'cleanup.policy=compact\b') "$topic has RF=1 and compaction."
        $expectedPartitions=1
        if ($topic -eq 'fleet-cdc-connect-offsets') { $expectedPartitions=3 }
        Assert-True ($desc -match "PartitionCount:\s*$expectedPartitions\b") "$topic has expected partition count."
    }

    Write-Host "`n=== 5. VALIDATE CONNECTOR AND SMT WITHOUT REGISTRATION ===" -ForegroundColor Cyan
    $pluginClass='io.debezium.connector.postgresql.PostgresConnector'
    $candidate=@{
        name='fleet-s501-validation-only'
        'connector.class'=$pluginClass
        'database.hostname'='postgres'
        'database.port'='5432'
        'database.user'='fleet_cdc'
        'database.password'=$settings.CDC_POSTGRES_PASSWORD
        'database.dbname'=$settings.POSTGRES_DB
        'topic.prefix'='fleet-s501-validation'
        'plugin.name'='pgoutput'
        'slot.name'='fleet_outbox'
        'publication.name'='fleet_outbox_pub'
        'publication.autocreate.mode'='disabled'
        'table.include.list'='public.outbox_events'
        'snapshot.mode'='no_data'
        'transforms'='outbox'
        'transforms.outbox.type'='io.debezium.transforms.outbox.EventRouter'
        'transforms.outbox.table.expand.json.payload'='true'
    }
    # Validation is a dry run of configuration, not a POST to /connectors.
    # Do not print response bodies or config values: the connector password may be present.
    try {
        $validation=Invoke-RestMethod -Method Put -Uri "$baseUrl/connector-plugins/$pluginClass/config/validate" `
            -ContentType 'application/json' -Body ($candidate | ConvertTo-Json -Depth 5) -TimeoutSec 60
    } catch {
        throw 'Connector config validation REST request failed (response suppressed to protect credentials).'
    }
    if ($validation.error_count -ne 0) {
        $fields=@($validation.configs | Where-Object { $_.value.errors.Count -gt 0 } | ForEach-Object { $_.definition.name })
        throw "Connector validation errors in fields: $($fields -join ', ')."
    }
    $transformFields=@($validation.configs | Where-Object { $_.definition.name -eq 'transforms.outbox.table.expand.json.payload' })
    Assert-True ($transformFields.Count -eq 1) 'Outbox EventRouter SMT loaded and exposes JSON expansion setting.'
    $connectors=Invoke-RestMethod -Uri "$baseUrl/connectors" -TimeoutSec 15
    Assert-True (@($connectors | Where-Object { $null -ne $_ }).Count -eq 0) 'No connector registered; no CDC business publication started.'
    $slotCount=D @core @psql -c 'SELECT count(*) FROM pg_replication_slots'
    Assert-True ($slotCount -eq '0') 'No permanent slot after config validation.'
    Write-Host "`nS5.01 CDC QUALIFICATION PASSED" -ForegroundColor Green
}
catch {
    if ($started) {
        & docker @cdc ps -a
        # The stack is disposable; redact both generated passwords before printing diagnostics.
        try {
            $savedPreference=$ErrorActionPreference
            $ErrorActionPreference='Continue'
            $diagnostics=@(& docker @cdc logs --tail 40 postgres cdc-init kafka-connect 2>&1)
            foreach ($line in $diagnostics) {
                $sanitized=[string]$line
                foreach ($secret in @($settings.POSTGRES_PASSWORD,$settings.CDC_POSTGRES_PASSWORD)) {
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
        if ($started) { D @cdc down --volumes }
    } finally {
        foreach ($key in $previous.Keys) {
            [Environment]::SetEnvironmentVariable($key,$previous[$key],'Process')
        }
        Pop-Location
    }
}
