# Persistent, dedicated local demo. Never removes volumes and never uses the default project.
param(
    [ValidateSet('New','Resume','Start','Stop','Status','RefreshGPS','Style')][string]$Action='New',
    [ValidateRange(500,3000)][int]$Orders=2000
)
$ErrorActionPreference='Stop'
$project='fleet-s702-demo'
$state='.fleet-demo'
$environmentFile="$state/.env"
$marker="$state/ready"
$base=@('compose','-p',$project,'-f','docker-compose.yml','--env-file','.env.example',
    '--env-file',$environmentFile,'--profile','core','--profile','cdc','--profile','analytics','--profile','bi')
$active=@('compose','-p',$project,'-f','docker-compose.yml','-f','docker-compose.cdc-active.yml',
    '--env-file','.env.example','--env-file',$environmentFile,'--profile','core','--profile','cdc','--profile','analytics','--profile','bi')
$previous=@{}
$utf8=[System.Text.UTF8Encoding]::new($false)
$rootUrl='http://127.0.0.1:28092'
function D {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker failed (exit $LASTEXITCODE)." }
}
function Set-ProcessSetting($key,$value) {
    if (-not $previous.ContainsKey($key)) {
        $previous[$key]=[Environment]::GetEnvironmentVariable($key,'Process')
    }
    [Environment]::SetEnvironmentVariable($key,$value,'Process')
}
function Run-Probe {
    & python tools/simulation/s702_demo.py @args
    if ($LASTEXITCODE -ne 0) { throw "S7.02 pipeline probe failed (exit $LASTEXITCODE)." }
}
function Open-Dashboard {
    Write-Host "Login: fleet_demo_admin"
    Write-Host 'Demo password copied to clipboard; stored locally in .fleet-demo/.env (never commit).'
    Set-Clipboard -Value $settings['SUPERSET_ADMIN_PASSWORD']
    Write-Host "$rootUrl/superset/dashboard/fleet-delivery-performance/"
    Write-Host "$rootUrl/superset/dashboard/fleet-data-quality/"
    Start-Process "$rootUrl/superset/dashboard/fleet-delivery-performance/"
}
Push-Location (Join-Path $PSScriptRoot '..')
try {
    if ($Action -in @('New','Resume','Start','RefreshGPS')) {
        & python -c "import kafka, psycopg2"
        if ($LASTEXITCODE -ne 0) { throw 'Activate the existing project .venv.' }
    }
    if ($Action -eq 'New') {
        if (Test-Path $state) { throw 'Demo state already exists. Use Start for a qualified demo. Do not regenerate into existing volumes.' }
        $volumes=@(D volume ls -q --filter "label=com.docker.compose.project=$project")
        $containers=@(D ps -aq --filter "label=com.docker.compose.project=$project")
        if ($volumes.Count -gt 0 -or $containers.Count -gt 0) {
            throw 'Dedicated Docker project already exists. Refusing to initialize.'
        }
        $settings=@{
            POSTGRES_DB='fleet_demo_s702'; POSTGRES_USER='demo_admin'
            POSTGRES_HOST='127.0.0.1'; POSTGRES_PORT='25472'
            KAFKA_PORT='29072'; KAFKA_BOOTSTRAP_SERVERS='127.0.0.1:29072'
            CDC_CONNECT_PORT='28072'; S502_CONNECT_URL='http://127.0.0.1:28072'
            SUPERSET_PORT='28092'; SUPERSET_ADMIN_USERNAME='fleet_demo_admin'
            FLEET_S702_PROJECT=$project
            CDC_CONNECT_URL='http://kafka-connect:8083'
            CDC_CONNECTOR_NAME='fleet-orders-cdc-prod'; CDC_SLOT_NAME='fleet_outbox'
            CDC_OFFSET_FLUSH_INTERVAL_MS='2000'; CDC_MONITORING_ENABLED='false'
            CONSUMER_METRICS_INTERVAL_SECONDS='10'; LAG_COLLECTION_INTERVAL_SECONDS='10'
            CDC_COLLECTION_INTERVAL_SECONDS='10'; ANALYTICS_SYNC_INTERVAL_SECONDS='15'
            ANALYTICS_DIMENSIONS_INTERVAL_SECONDS='15'; ANALYTICS_MARTS_INTERVAL_SECONDS='30'
        }
        foreach ($name in @('POSTGRES_PASSWORD','CDC_POSTGRES_PASSWORD','SUPERSET_META_PASSWORD',
                'SUPERSET_ADMIN_PASSWORD','CLICKHOUSE_ADMIN_PASSWORD','CLICKHOUSE_ANALYTICS_PASSWORD',
                'CLICKHOUSE_SYNC_PASSWORD','CLICKHOUSE_BI_PASSWORD')) {
            $settings[$name]=[guid]::NewGuid().ToString('N')
        }
        $settings['SUPERSET_SECRET_KEY']=[guid]::NewGuid().ToString('N')+[guid]::NewGuid().ToString('N')
        New-Item -ItemType Directory -Path $state | Out-Null
        $lines=@($settings.Keys | Sort-Object | ForEach-Object { "$_=$($settings[$_])" })
        [System.IO.File]::WriteAllText((Join-Path (Get-Location).Path $environmentFile),
            (($lines -join "`n")+"`n"),$utf8)
    } else {
        if (-not (Test-Path $environmentFile)) { throw 'Demo has not been initialized.' }
        $settings=@{}
        foreach ($line in Get-Content -LiteralPath $environmentFile) {
            if ($line -notmatch '^([A-Z0-9_]+)=([A-Za-z0-9_.:/-]+)$') { throw 'Unexpected local demo environment entry.' }
            $settings[$Matches[1]]=$Matches[2]
        }
    }
    if ($settings.POSTGRES_DB -ne 'fleet_demo_s702' -or $settings.FLEET_S702_PROJECT -ne $project -or
        $settings.POSTGRES_HOST -ne '127.0.0.1' -or $settings.POSTGRES_PORT -ne '25472' -or
        $settings.KAFKA_PORT -ne '29072' -or $settings.KAFKA_BOOTSTRAP_SERVERS -ne '127.0.0.1:29072' -or
        $settings.CDC_CONNECT_PORT -ne '28072' -or $settings.S502_CONNECT_URL -ne 'http://127.0.0.1:28072' -or
        $settings.SUPERSET_PORT -ne '28092') { throw 'Unexpected demo environment identity.' }
    foreach ($name in $settings.Keys) { Set-ProcessSetting $name $settings[$name] }
    Set-ProcessSetting 'PYTHONPATH' (Join-Path (Get-Location).Path 'shared/python')
    switch ($Action) {
        'Stop' { D @active stop; return }
        'Status' { D @active ps -a; return }
        'Start' {
            if (-not (Test-Path $marker)) { throw 'Demo initialization incomplete; inspect state, do not reseed.' }
            D @active up -d --wait --wait-timeout 300 postgres kafka kafka-connect clickhouse processing-consumer analytics-consumer scheduled-jobs-core scheduled-jobs-analytics superset
            Run-Probe refresh
            Open-Dashboard
            return
        }
        'Style' {
            if (-not (Test-Path $marker)) { throw 'Demo not qualified. Use Resume first.' }
            Write-Host '=== UPDATE VERSIONED DASHBOARD DESIGN ==='
            D @active build superset-init
            D @active run --rm --no-deps -T --entrypoint python superset-init /opt/fleet-bi/provision_demo.py
            Write-Host 'S7.02 DASHBOARD DESIGN UPDATED' -ForegroundColor Green
            Write-Host "$rootUrl/superset/dashboard/fleet-delivery-performance/"
            Write-Host "$rootUrl/superset/dashboard/fleet-data-quality/"
            return
        }
        'RefreshGPS' {
            if (-not (Test-Path $marker)) { throw 'Demo not qualified.' }
            Run-Probe refresh
            return
        }
    }
    if ($Action -eq 'Resume') {
        if (Test-Path $marker) { throw 'Demo already qualified. Use Start.' }
        Write-Host '=== 1. RESUME EXISTING CDC-ONLY PROJECT ==='
        D @active config --quiet
        D @active up -d --wait --wait-timeout 300 postgres kafka kafka-connect clickhouse processing-consumer analytics-consumer scheduled-jobs-core scheduled-jobs-analytics
        if (-not (Test-Path "$state/report.json")) {
            Write-Host '=== 2. RECOVER HISTORICAL IDENTITIES AND QUALIFY ==='
            Run-Probe resume $Orders
        } else {
            Write-Host 'Existing pipeline report; continuing only with BI qualification.'
        }
    } else {
        Write-Host '=== 1. DEDICATED PERSISTENT PROJECT ==='
        D @base config --quiet
        D @active config --quiet
        D @base up -d --build --wait --wait-timeout 300 postgres kafka db-producer kafka-connect clickhouse processing-consumer analytics-consumer
        $topics=@('exec','-T','kafka','/opt/kafka/bin/kafka-topics.sh','--bootstrap-server','kafka:19092')
        D @base @topics --create --if-not-exists --topic orders-events --partitions 3 --replication-factor 1 --config retention.ms=604800000
        D @base @topics --create --if-not-exists --topic __debezium-heartbeat.fleet-orders-cdc-prod --partitions 1 --replication-factor 1 --config cleanup.policy=compact
        D @base @topics --create --if-not-exists --topic fleet-orders-cdc-prod.technical.cdc_heartbeat --partitions 1 --replication-factor 1 --config retention.ms=86400000
        Write-Host '=== 2. CDC CUTOVER AND DEMO GENERATION ==='
        Run-Probe new $Orders
    }
    Write-Host '=== 3. SUPERSET DASHBOARDS AND API CHECK ==='
    D @active up -d --build --wait --wait-timeout 300 superset
    D @active run --rm --no-deps -T --entrypoint python superset-init /opt/fleet-bi/provision_demo.py
    Run-Probe refresh
    [System.IO.File]::WriteAllText((Join-Path (Get-Location).Path $marker),"Qualified pipeline and dashboard API.",$utf8)
    Open-Dashboard
    Write-Host '=== 4. VISUAL ACCEPTANCE ==='
    Write-Host 'Check 2 dashboards, 11 charts, daily volume/late bars, driver table, no chart errors.'
    $answer=Read-Host 'Both dashboards rendered correctly (OUI/NON)'
    try { if ((Get-Clipboard -Raw) -eq $settings['SUPERSET_ADMIN_PASSWORD']) { Set-Clipboard -Value '' } } catch {}
    if ($answer -ine 'OUI') { throw 'Visual confirmation pending; demo is preserved for inspection.' }
    Write-Host 'S7.02 FINAL SIMULATION & DASHBOARDS PASSED' -ForegroundColor Green
    Write-Host 'Demo remains running. Stop with -Action Stop; restart with -Action Start.'
    Write-Host 'Report: .fleet-demo/report.json'
} finally {
    foreach ($name in $previous.Keys) {
        [Environment]::SetEnvironmentVariable($name,$previous[$name],'Process')
    }
    Pop-Location
}
