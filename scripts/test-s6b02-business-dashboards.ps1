# Isolated dashboard acceptance with a manual rendering check.
param([int]$PostgresPort=25461, [int]$SupersetPort=28090)
$ErrorActionPreference='Stop'
$project='fleet-s6b02-bi-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','-f','tools/superset/s6b02.compose.override.yml','--env-file','.env.example',
    '--profile','core','--profile','analytics','--profile','bi')
$settings=@{
    POSTGRES_DB='fleet_s6b02_bi'; POSTGRES_USER='test_user'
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
    Write-Host '=== 2. HEALTH ==='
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
    Write-Host '=== 3. DASHBOARD API AND FIXTURE ==='
    D @compose run --rm --no-deps -T --entrypoint python superset-init /probe/s6b02_acceptance.py
    Write-Host '=== 4. VISUAL ACCEPTANCE (LOCAL BROWSER) ==='
    Write-Host "Login: fleet_test_admin"
    Write-Host 'Temporary password copied to clipboard; paste into the login form.'
    Set-Clipboard -Value $settings['SUPERSET_ADMIN_PASSWORD']
    $root="http://127.0.0.1:$SupersetPort"
    Write-Host "$root/superset/dashboard/fleet-delivery-performance/"
    Write-Host "$root/superset/dashboard/fleet-data-quality/"
    Start-Process "$root/superset/dashboard/fleet-data-quality/"
    Write-Host 'Check 5 delivery charts: 3 orders, 2 delivered, 50%, 60 min, MAD 140.40, Centre/Nord.'
    Write-Host 'Check 3 fleet charts: 2 drivers, 3 GPS flags, 2 alert categories.'
    Write-Host 'GPS count is rolling 5 minutes; it can become 0 if you wait too long.'
    $answer=Read-Host 'Both dashboards rendered correctly without errors (OUI/NON)'
    if ($answer -ine 'OUI') { throw 'Manual dashboard acceptance not confirmed' }
    Write-Host 'S6b.02 BUSINESS DASHBOARDS PASSED' -ForegroundColor Green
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
        try { if ((Get-Clipboard -Raw) -eq $settings['SUPERSET_ADMIN_PASSWORD']) { Set-Clipboard -Value '' } } catch {}
        foreach ($name in $previous.Keys) {
            [Environment]::SetEnvironmentVariable($name,$previous[$name],'Process')
        }
        Pop-Location
    }
}
