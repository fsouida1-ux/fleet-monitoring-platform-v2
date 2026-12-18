# S4.01: qualify ClickHouse and its Python driver using disposable containers.
$ErrorActionPreference = 'Stop'
$project = 'fleet-s401-qualification-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose = @('compose','-p',$project,'-f','tools/clickhouse/qualification.compose.yml')
$started = $false

function D {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker command failed: exit $LASTEXITCODE" }
}

Push-Location (Join-Path $PSScriptRoot '..')
try {
    Write-Host "=== 1. ISOLATED CLICKHOUSE: $project ==="
    D @compose config --quiet
    $started = $true
    D @compose up -d --wait --wait-timeout 180 clickhouse
    Write-Host '=== 2. IMAGE DIGEST AND CLIENT BUILD ==='
    D image inspect clickhouse/clickhouse-server:26.8.68.13@sha256:9205f6c71a82f334da021f0cabfd8cfab1bdb0e5c249d36dbfc6d99f3801bceb --format '{{json .RepoDigests}}'
    D @compose build probe
    Write-Host '=== 3. CAPABILITY TEST ==='
    D @compose run --rm --no-deps -T probe qualify
    Write-Host '=== 4. RECREATE SERVER WITH SAME VOLUME ==='
    D @compose stop clickhouse
    D @compose up -d --force-recreate --wait --wait-timeout 180 clickhouse
    D @compose run --rm --no-deps -T probe verify-restart
    Write-Host 'S4.01 CLICKHOUSE QUALIFICATION PASSED' -ForegroundColor Green
}
catch {
    if ($started) {
        & docker @compose logs --tail 80 clickhouse
        & docker @compose ps -a
    }
    throw
}
finally {
    try {
        if ($started) {
            Write-Host "=== 5. CLEANUP ONLY $project ==="
            D @compose down --volumes
        }
    }
    finally {
        Pop-Location
    }
}
