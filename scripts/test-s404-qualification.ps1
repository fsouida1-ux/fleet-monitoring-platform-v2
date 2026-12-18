# Candidate test on disposable named volumes. No host Superset port.
param([int]$PostgresPort=25446)
$ErrorActionPreference='Stop'
$project='fleet-s404-qualification-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','-f','tools/superset/qualification.compose.override.yml',
    '--env-file','.env.example','--profile','core','--profile','analytics','--profile','bi')
$settings=@{
    POSTGRES_DB='fleet_s404_qualification'; POSTGRES_USER='test_user'
    POSTGRES_PASSWORD=[guid]::NewGuid().ToString('N')
    POSTGRES_PORT="$PostgresPort"
    SUPERSET_SECRET_KEY=([guid]::NewGuid().ToString('N')+[guid]::NewGuid().ToString('N'))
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
    D pull apache/superset:6.1.0
    D image inspect --format '{{json .RepoDigests}}' apache/superset:6.1.0
    $started=$true
    D @compose up -d --wait --wait-timeout 180 postgres clickhouse
    D @compose exec -T clickhouse bash /opt/fleet/migrations/apply-schema.sh
    D @compose exec -T postgres psql -U test_user -d fleet_s404_qualification -v ON_ERROR_STOP=1 -c 'CREATE DATABASE superset_meta'
    Write-Host '=== 2. BUILD CANDIDATE ==='
    D @compose build superset-probe
    Write-Host '=== 3. QUALIFY SUPERSET, METADATA AND CLICKHOUSE ==='
    D @compose run --rm --no-deps -T superset-probe
    Write-Host 'S4.04 SUPERSET QUALIFICATION PASSED' -ForegroundColor Green
}
catch {
    if ($started) {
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
