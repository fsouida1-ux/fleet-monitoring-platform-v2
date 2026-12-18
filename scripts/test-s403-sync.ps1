# Real PostgreSQL/ClickHouse synchronization test on disposable named volumes.
param([int]$PostgresPort=25443)
$ErrorActionPreference='Stop'
$project='fleet-s403-sync-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','-f','tools/simulation/s403-sync.compose.override.yml',
    '--env-file','.env.example','--profile','core','--profile','analytics')
$settings=@{
    POSTGRES_DB='fleet_s403'; POSTGRES_USER='test_user'; POSTGRES_PASSWORD='smoke-only-not-a-secret'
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
    D @compose build sync-probe
    Write-Host '=== 2. REVERSE COMMIT ORDER AND REPLAY ==='
    D @compose run --rm --no-deps -T sync-probe
    Write-Host 'S4.03 RAW SYNC PASSED' -ForegroundColor Green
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
