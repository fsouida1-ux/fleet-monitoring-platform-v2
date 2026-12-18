# Test the real analytics profile, never a developer volume.
$ErrorActionPreference = 'Stop'
$project = 'fleet-s401-storage-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose = @('compose','-p',$project,'-f','docker-compose.yml','-f','tools/clickhouse/storage.compose.override.yml','--env-file','.env.example','--profile','analytics')
$envNames = @('CLICKHOUSE_ADMIN_PASSWORD','CLICKHOUSE_ANALYTICS_PASSWORD','CLICKHOUSE_SYNC_PASSWORD','CLICKHOUSE_BI_PASSWORD')
$previous = @{}
$started = $false
function D {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker command failed: exit $LASTEXITCODE" }
}
Push-Location (Join-Path $PSScriptRoot '..')
try {
    foreach ($name in $envNames) {
        $previous[$name] = [Environment]::GetEnvironmentVariable($name,'Process')
        [Environment]::SetEnvironmentVariable($name, [guid]::NewGuid().ToString('N'), 'Process')
    }
    Write-Host "=== 1. ISOLATED STORAGE: $project ==="
    D @compose config --quiet
    $started = $true
    D @compose up -d --wait --wait-timeout 180 clickhouse
    D @compose build storage-probe
    Write-Host '=== 2. RAW SCHEMA, REPLAY AND ACCESS CONTROL ==='
    D @compose run --rm --no-deps -T storage-probe seed
    Write-Host '=== 3. RECREATE WITH SAME DATA ==='
    D @compose stop clickhouse
    D @compose up -d --force-recreate --wait --wait-timeout 180 clickhouse
    D @compose run --rm --no-deps -T storage-probe verify-restart
    Write-Host 'S4.01 STORAGE PASSED' -ForegroundColor Green
}
catch {
    if ($started) {
        & docker @compose logs --tail 100 clickhouse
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
            [Environment]::SetEnvironmentVariable($name, $previous[$name], 'Process')
        }
        Pop-Location
    }
}
