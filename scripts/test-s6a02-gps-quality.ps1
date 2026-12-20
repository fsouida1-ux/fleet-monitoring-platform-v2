# GPS data quality on disposable named volumes.
param([int]$PostgresPort=25457)
$ErrorActionPreference='Stop'
$project='fleet-s6a02-gps-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','-f','tools/simulation/s6a02-gps.compose.override.yml',
    '--env-file','.env.example','--profile','core','--profile','analytics')
$settings=@{
    POSTGRES_DB='fleet_s6a02_gps'; POSTGRES_USER='test_user'; POSTGRES_PASSWORD='smoke-only-not-a-secret'
    POSTGRES_PORT="$PostgresPort"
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
    D @compose up -d --wait --wait-timeout 180 postgres clickhouse
    D @compose build gps-probe
    Write-Host '=== 2. APPLY ADDITIVE SCHEMA MIGRATIONS ==='
    D @compose exec -T clickhouse bash /opt/fleet/migrations/apply-schema.sh
    D @compose exec -T clickhouse bash /opt/fleet/migrations/apply-schema.sh
    Write-Host '=== 3. GPS QUALITY AND LATE DAYS ==='
    D @compose run --rm --no-deps -T gps-probe
    Write-Host 'S6a.02 GPS QUALITY PASSED' -ForegroundColor Green
}
catch {
    if ($started) {
        & docker @compose logs --tail 100 postgres clickhouse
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
