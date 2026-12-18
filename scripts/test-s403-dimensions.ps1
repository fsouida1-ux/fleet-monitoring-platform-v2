# Real dimensions and non-destructive schema migration on disposable named volumes.
param([int]$PostgresPort=25444)
$ErrorActionPreference='Stop'
$project='fleet-s403-dims-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','-f','tools/simulation/s403-dimensions.compose.override.yml',
    '--env-file','.env.example','--profile','core','--profile','analytics')
$settings=@{
    POSTGRES_DB='fleet_s403_dims'; POSTGRES_USER='test_user'; POSTGRES_PASSWORD='smoke-only-not-a-secret'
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
    D @compose build dimensions-probe
    Write-Host '=== 2. EXISTING RAW DATA AND IDEMPOTENT SCHEMA MIGRATION ==='
    D @compose run --rm --no-deps -T dimensions-probe seed
    D @compose exec -T clickhouse bash /opt/fleet/migrations/apply-schema.sh
    D @compose exec -T clickhouse bash /opt/fleet/migrations/apply-schema.sh
    Write-Host '=== 3. DIMENSIONS, TOMBSTONES AND CALENDAR ==='
    D @compose run --rm --no-deps -T dimensions-probe verify
    Write-Host 'S4.03 DIMENSIONS PASSED' -ForegroundColor Green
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
