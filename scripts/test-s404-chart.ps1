# Mandatory manual SQL Lab and chart acceptance on disposable BI data.
param([int]$PostgresPort=25446, [int]$SupersetPort=28088)
$ErrorActionPreference='Stop'
$project='fleet-s404-chart-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','--env-file','.env.example',
    '--profile','core','--profile','analytics','--profile','bi')
$settings=@{
    POSTGRES_DB='fleet_s404_chart'; POSTGRES_USER='test_user'
    POSTGRES_PASSWORD=[guid]::NewGuid().ToString('N')
    POSTGRES_PORT="$PostgresPort"; SUPERSET_PORT="$SupersetPort"
    SUPERSET_SECRET_KEY=([guid]::NewGuid().ToString('N')+[guid]::NewGuid().ToString('N'))
    SUPERSET_META_PASSWORD=[guid]::NewGuid().ToString('N')
    SUPERSET_ADMIN_USERNAME='fleet_test_admin'
    SUPERSET_ADMIN_PASSWORD=[guid]::NewGuid().ToString('N')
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
    D @compose up -d --build superset
    Write-Host '=== 2. HEALTH AND METADATA ISOLATION ==='
    $until=(Get-Date).AddSeconds(180)
    $healthy=$false
    while ((Get-Date) -lt $until) {
        try {
            $r=Invoke-WebRequest -Uri "http://127.0.0.1:$SupersetPort/health" -UseBasicParsing -TimeoutSec 5
            if ($r.StatusCode -eq 200) { $healthy=$true; break }
        }
        catch {}
        Start-Sleep -Seconds 2
    }
    if (-not $healthy) { throw 'Superset health timeout' }
    $login=Invoke-WebRequest -Uri "http://127.0.0.1:$SupersetPort/login/" -UseBasicParsing -TimeoutSec 10
    if ($login.StatusCode -ne 200) { throw 'Login page unavailable' }
    Write-Host 'PASS: HTTP health and login page'

    Write-Host '=== 3. SEED THREE DISPOSABLE MART ROWS ==='
    $seed = @"
INSERT INTO marts.fact_deliveries
(order_id,event_id,event_seq,schema_version,legacy_order,selection_basis,status,event_time,received_at)
VALUES
(1,'s404-chart-1',1,2,0,'SEQUENCE','DELIVERED',now64(3),now64(3)),
(2,'s404-chart-2',1,2,0,'SEQUENCE','DELIVERED',now64(3),now64(3)),
(3,'s404-chart-3',1,2,0,'SEQUENCE','CANCELLED',now64(3),now64(3))
"@
    D @compose exec -T --interactive=false clickhouse clickhouse-client --user fleet_ch_admin --password $settings.CLICKHOUSE_ADMIN_PASSWORD --query $seed
    $rows=D @compose exec -T --interactive=false clickhouse clickhouse-client --user fleet_bi --password $settings.CLICKHOUSE_BI_PASSWORD --query "SELECT status,count() FROM marts.fact_deliveries GROUP BY status ORDER BY status FORMAT TSV"
    if (($rows -join "|") -ne "CANCELLED`t1|DELIVERED`t2") { throw 'Fixture mismatch' }
    Write-Host 'PASS: fixture CANCELLED=1, DELIVERED=2 via fleet_bi'

    Write-Host '=== 4. MANUAL UI ACCEPTANCE ==='
    $url="http://127.0.0.1:$SupersetPort"
    Start-Process $url
    Set-Clipboard -Value $settings.SUPERSET_ADMIN_PASSWORD
    Write-Host "Superset: $url"
    Write-Host "Username: $($settings.SUPERSET_ADMIN_USERNAME)"
    Write-Host 'Temporary admin password copied to clipboard. Paste it in the login form.'
    if ((Read-Host 'After successful login, enter oui') -ne 'oui') { throw 'Login not confirmed' }
    $uri="clickhousedb://fleet_bi:$($settings.CLICKHOUSE_BI_PASSWORD)@clickhouse:8123/marts"
    Set-Clipboard -Value $uri
    Write-Host 'Temporary SQLAlchemy URI copied to clipboard. Paste it in Database Connections.'
    Write-Host 'Name: Fleet ClickHouse Test. Disable async queries, DML, CTAS, CVAS.'
    Write-Host 'SQL Lab: SELECT status,count() AS total FROM marts.fact_deliveries GROUP BY status ORDER BY status'
    Write-Host 'Expected: CANCELLED=1, DELIVERED=2. Save SQL Lab query as a dataset; Bar Chart: status and SUM(total).'
    Write-Host 'Save screenshots of SQL Lab results and chart only (no credentials).'
    if ((Read-Host 'If query AND chart match expected values, enter oui to clean up; otherwise non') -ne 'oui') {
        throw 'Manual SQL Lab / chart not confirmed'
    }
    Write-Host 'S4.04 SQL LAB AND CHART MANUALLY CONFIRMED' -ForegroundColor Green
}
catch {
    if ($started) {
        & docker @compose ps -a
        & docker @compose logs --tail 75 superset-init superset clickhouse-schema
    }
    throw
}
finally {
    try {
        if ($started) { D @compose down --volumes }
    }
    finally {
        try {
            $clip=Get-Clipboard -Raw
            if ($clip -eq $settings.SUPERSET_ADMIN_PASSWORD -or
                ($uri -and $clip -eq $uri)) { Set-Clipboard -Value ' ' }
        }
        catch {}
        foreach ($name in $previous.Keys) {
            [Environment]::SetEnvironmentVariable($name,$previous[$name],'Process')
        }
        Pop-Location
    }
}
