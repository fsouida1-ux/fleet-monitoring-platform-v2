# Isolated crash acceptance; no changes to production containers or volumes.
param([int]$PostgresPort=25436,[int]$KafkaPort=29096)
$ErrorActionPreference='Stop'
$project='fleet-s306-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','--env-file','.env.example','--profile','core','--profile','tools')
$probe=$compose + @('-f','tools/simulation/s306-compose.override.yml')
$settings=@{
    POSTGRES_DB='fleet_s306'; POSTGRES_USER='test_user'; POSTGRES_PASSWORD='smoke-only-not-a-secret'
    POSTGRES_PORT="$PostgresPort"; KAFKA_PORT="$KafkaPort"
    S306_MODE='observe'; S306_EVENT_ID='unset'; S306_TOPIC='gps-events'; S306_PARTITION='0'
}
$previous=@{}
$started=$false

function D {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker command failed: $LASTEXITCODE" }
}
function Check {
    D @compose run --rm --no-deps -T --entrypoint python historical-generator crash_acceptance.py --isolated @args
}
function Wait-Marker([string]$marker) {
    $deadline=(Get-Date).AddSeconds(120)
    do {
        $logs=(D @probe logs --no-color processing-consumer) -join "`n"
        if ($logs.Contains($marker)) { Write-Host $marker; return }
        $id=(D @probe ps -a -q processing-consumer)
        if ((D inspect --format '{{.State.Running}}' $id) -ne 'true') {
            throw 'Probe stopped before expected marker'
        }
        Start-Sleep -Seconds 1
    } while ((Get-Date) -lt $deadline)
    throw "Missing crash marker: $marker"
}
function Checkpoint([int]$index,[int]$effects,[int]$committed,[switch]$wait) {
    $params=@('checkpoint','--index',"$index",'--effects',"$effects",'--committed',"$committed")
    if ($wait) { $params += '--wait' }
    $output=@(Check @params)
    $output | ForEach-Object { Write-Host $_ }
    $finger=@($output | Where-Object { $_ -like 'FINGERPRINT=*' })
    if ($finger.Count -ne 1) { throw 'Missing checkpoint fingerprint' }
    return $finger[0]
}
function Assert-Exit([int]$expected) {
    $id=(D @compose ps -a -q processing-consumer)
    $state=(D inspect --format '{{.State.Status}}|{{.State.ExitCode}}|{{.RestartCount}}' $id)
    Write-Host "processing-consumer: $state"
    if ($state -ne "exited|$expected|0") { throw "Unexpected exit state: $state" }
}
Push-Location (Join-Path $PSScriptRoot '..')
try {
    foreach ($key in $settings.Keys) {
        $previous[$key]=[Environment]::GetEnvironmentVariable($key,'Process')
        [Environment]::SetEnvironmentVariable($key,$settings[$key],'Process')
    }
    Write-Host "=== 1. ISOLATED PROJECT: $project ==="
    D @probe config --quiet
    $started=$true
    D @compose up -d --wait --wait-timeout 180 postgres kafka
    D @compose run --rm --no-deps -T kafka-init
    D @compose build processing-consumer historical-generator
    Check init

    for ($i=0; $i -lt 6; $i++) {
        $mode=if ($i -lt 3) { 'before_write' } else { 'after_write' }
        $effects=if ($i -lt 3) { 0 } else { 1 }
        $eventId=('00000306-0000-4000-8000-{0:D12}' -f $i)
        $next=$i+1
        Write-Host "=== CRASH $next/6 - $mode ==="
        Check publish --index $i --stop $next
        $env:S306_MODE=$mode
        $env:S306_EVENT_ID=$eventId
        D @probe up -d --no-deps --force-recreate processing-consumer
        Wait-Marker "S306_BARRIER mode=$mode event_id=$eventId offset=$i"
        $before=Checkpoint $i $effects $i

        D @probe kill --signal SIGKILL processing-consumer
        Assert-Exit 137
        $after=Checkpoint $i $effects $i
        if ($before -ne $after) { throw 'Database effect changed across SIGKILL' }

        $env:S306_MODE='observe'
        D @probe up -d --no-deps --force-recreate processing-consumer
        Wait-Marker "S306_REPLAY mode=observe event_id=$eventId offset=$i"
        $recovered=Checkpoint $i 1 $next -wait
        if ($effects -eq 1 -and $recovered -ne $before) {
            throw 'Replay changed already durable database rows'
        }
        D @probe stop processing-consumer
        Assert-Exit 0
        Write-Host "CRASH $next/6 PASS: same source record replayed, exactly one durable effect"
    }

    Write-Host '=== 8. NORMAL CONSUMER AND 1000-EVENT RECONCILIATION ==='
    # Recreate without the override: normal consumer command, no test hook.
    D @compose up -d --no-deps --force-recreate processing-consumer
    Check publish --index 6 --stop 1000
    Check reconcile
    D @compose stop processing-consumer
    Assert-Exit 0
    Write-Host 'S3.06 GPS CRASH ACCEPTANCE PASSED' -ForegroundColor Green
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
