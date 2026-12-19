# Mandatory S4.05 acceptance: disposable containers and volumes only.
param([int]$PostgresPort=25445,[int]$KafkaPort=29045)
$ErrorActionPreference='Stop'
$project='fleet-s405-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','-f','tools/simulation/s405-compose.override.yml',
    '--env-file','.env.example','--profile','core','--profile','analytics')
$probe=$compose + @('-f','tools/simulation/s405-crash.compose.override.yml')
$settings=@{
    POSTGRES_DB='fleet_s405'; POSTGRES_USER='test_user'; POSTGRES_PASSWORD='smoke-only-not-a-secret'
    POSTGRES_PORT="$PostgresPort"; KAFKA_PORT="$KafkaPort"
    CONSUMER_RETRY_DELAYS_SECONDS='1,2,4'; CONSUMER_RETRY_JITTER_RATIO='0'
    CONSUMER_INFRA_INITIAL_SECONDS='1'; CONSUMER_INFRA_MAX_SECONDS='4'
    ANALYTICS_BATCH_MAX_RECORDS='100'; ANALYTICS_BATCH_MAX_AGE_SECONDS='1'
    S405_START=[DateTime]::UtcNow.AddHours(-1).ToString('yyyy-MM-ddTHH:mm:ss+00:00')
    S405_MODE='observe'; S405_EVENT_ID='unset'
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
function Check {
    D @compose run --rm --no-deps -T analytics-probe @args
}
function Wait-Log([string]$pattern) {
    $deadline=(Get-Date).AddSeconds(180)
    do {
        $logs=(D @compose logs --no-color analytics-consumer) -join "`n"
        $m=[regex]::Match($logs,$pattern)
        if ($m.Success) { Write-Host $m.Value; return }
        $id=(D @compose ps -a -q analytics-consumer)
        if ((D inspect --format '{{.State.Running}}' $id) -ne 'true') {
            throw 'Analytics consumer exited before expected marker'
        }
        Start-Sleep -Seconds 1
    } while ((Get-Date) -lt $deadline)
    throw "Missing log: $pattern"
}
function Assert-Exit([string]$service,[int]$expected) {
    $id=(D @compose ps -a -q $service)
    $state=(D inspect --format '{{.State.Status}}|{{.State.ExitCode}}|{{.RestartCount}}' $id)
    Write-Host "${service}: $state"
    if ($state -ne "exited|$expected|0") { throw "Unexpected state: $service $state" }
}

Push-Location (Join-Path $PSScriptRoot '..')
try {
    foreach ($name in $settings.Keys) {
        $previous[$name]=[Environment]::GetEnvironmentVariable($name,'Process')
        [Environment]::SetEnvironmentVariable($name,$settings[$name],'Process')
    }
    Write-Host "=== 1. ISOLATED PROJECT: $project ==="
    D @probe config --quiet
    $started=$true
    D @compose up -d --build --wait --wait-timeout 180 postgres kafka kafka-init clickhouse db-producer processing-consumer analytics-consumer
    D @compose build analytics-probe
    Check drain
    D @compose stop analytics-consumer
    Assert-Exit analytics-consumer 0

    for ($i=0; $i -lt 6; $i++) {
        $mode=if ($i -lt 3) { 'before_write' } else { 'after_write' }
        $effects=if ($i -lt 3) { 0 } else { 1 }
        $topic=if ($i % 2 -eq 0) { 'gps-events' } else { 'orders-events' }
        $index=[int][Math]::Floor($i/2)
        Write-Host "=== CRASH $($i+1)/6: $mode $topic ==="
        $output=@(Check target --topic $topic --index $index)
        $output | ForEach-Object { Write-Host $_ }
        $target=@($output | Where-Object { $_ -like 'TARGET=*' })
        if ($target.Count -ne 1) { throw 'Missing crash target' }
        $fields=$target[0].Substring(7).Split('|')
        if ($fields.Count -ne 3) { throw 'Invalid target' }
        $eventId=$fields[0]; $partition=[int]$fields[1]; $physical=[int]$fields[2]
        $next=$physical+1
        $env:S405_MODE=$mode; $env:S405_EVENT_ID=$eventId
        $params=@('checkpoint','--topic',$topic,'--event-id',$eventId,'--partition',"$partition",'--offset',"$physical")
        D @probe up -d --no-deps --force-recreate analytics-consumer
        Wait-Log "S405_BARRIER mode=$mode event_id=$eventId offset=$physical"
        Check @params --effects $effects --committed $physical

        D @probe kill --signal SIGKILL analytics-consumer
        Assert-Exit analytics-consumer 137
        Check @params --effects $effects --committed $physical

        $env:S405_MODE='observe'
        D @probe up -d --no-deps --force-recreate analytics-consumer
        Wait-Log "S405_REPLAY_WRITTEN event_id=$eventId offset=$physical"
        Check @params --effects 1 --committed $next --wait
        D @probe stop analytics-consumer
        Assert-Exit analytics-consumer 0
        Write-Host "CRASH $($i+1)/6 PASS: replay and exactly one logical row"
    }

    Write-Host '=== 3. REAL CLICKHOUSE OUTAGE AND RECOVERY ==='
    # Normal command (no barrier), consumer remains alive during outage.
    D @compose up -d --no-deps --force-recreate analytics-consumer
    Wait-Log 'Analytics assigned:'
    D @compose stop clickhouse
    Check publish-gps --index 3 --stop 13
    Wait-Log 'Analytics partition paused: .*gps-events.*first_offset=3'
    Wait-Log 'Analytics partition pending: .*gps-events.*first_offset=3 failure=2'
    $logs=(D @compose logs --no-color analytics-consumer) -join "`n"
    $pending=[regex]::Matches($logs,'(?m)(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3}).*Analytics partition pending: .*gps-events.*first_offset=3 failure=([12])(?:\s|$)')
    if ($pending.Count -lt 2) { throw 'Missing backoff evidence' }
    $t1=[DateTime]::ParseExact($pending[0].Groups[1].Value,'yyyy-MM-dd HH:mm:ss,fff',[Globalization.CultureInfo]::InvariantCulture)
    $t2=[DateTime]::ParseExact($pending[1].Groups[1].Value,'yyyy-MM-dd HH:mm:ss,fff',[Globalization.CultureInfo]::InvariantCulture)
    $elapsed=($t2-$t1).TotalSeconds
    if ($pending[0].Groups[2].Value -ne '1' -or $pending[1].Groups[2].Value -ne '2' -or $elapsed -lt 0.9) {
        throw 'Expected delayed retry after first infrastructure failure'
    }
    Write-Host "BACKOFF PASS: delayed retry after $elapsed seconds"
    Check outage
    D @compose up -d --no-deps --wait --wait-timeout 180 clickhouse
    Check drain
    Write-Host 'CLICKHOUSE OUTAGE RECOVERY PASS'

    Write-Host '=== 4. RECONCILE 1000 CAMPAIGN EVENTS ==='
    Check finish
    Check reconcile
    D @compose stop analytics-consumer processing-consumer db-producer
    Assert-Exit analytics-consumer 0
    Assert-Exit processing-consumer 0
    Write-Host 'S4.05 ANALYTICS CRASH ACCEPTANCE PASSED' -ForegroundColor Green
}
catch {
    if ($started) {
        & docker @compose logs --tail 120 analytics-consumer processing-consumer db-producer clickhouse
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
