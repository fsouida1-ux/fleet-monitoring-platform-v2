# Two sequential isolated projects, independent credentials and fresh metadata.
param([int]$PostgresPort=25462, [int]$SupersetPort=28091)
$ErrorActionPreference='Stop'
$token=[guid]::NewGuid().ToString('N').Substring(0,10)
$previous=@{}
$active=$null
$bundleDir="reporting/superset/.s6b03-$token"
$destination='reporting/superset/fleet-dashboards.zip'

function D {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker command failed: exit $LASTEXITCODE" }
}

function Set-ProcessSetting($name,$value) {
    if (-not $previous.ContainsKey($name)) {
        $previous[$name]=[Environment]::GetEnvironmentVariable($name,'Process')
    }
    [Environment]::SetEnvironmentVariable($name,$value,'Process')
}

function New-Stack($mode) {
    $settings=@{
        POSTGRES_DB="fleet_s6b03_$mode"; POSTGRES_USER='test_user'
        POSTGRES_PORT="$PostgresPort"; SUPERSET_PORT="$SupersetPort"
        SUPERSET_ADMIN_USERNAME='fleet_test_admin'
        SUPERSET_SECRET_KEY=([guid]::NewGuid().ToString('N')+[guid]::NewGuid().ToString('N'))
        S6B03_BUNDLE_DIR="./$bundleDir"
    }
    foreach ($name in @('POSTGRES_PASSWORD','SUPERSET_META_PASSWORD','SUPERSET_ADMIN_PASSWORD',
        'CLICKHOUSE_ADMIN_PASSWORD','CLICKHOUSE_ANALYTICS_PASSWORD','CLICKHOUSE_SYNC_PASSWORD','CLICKHOUSE_BI_PASSWORD')) {
        $settings[$name]=[guid]::NewGuid().ToString('N')
    }
    foreach ($name in $settings.Keys) { Set-ProcessSetting $name $settings[$name] }
    return @('compose','-p',"fleet-s6b03-$mode-$token",'-f','docker-compose.yml',
        '-f','tools/superset/s6b03.compose.override.yml','--env-file','.env.example',
        '--profile','core','--profile','analytics','--profile','bi')
}

function Wait-Superset {
    $until=(Get-Date).AddSeconds(180)
    while ((Get-Date) -lt $until) {
        try {
            $r=Invoke-WebRequest -Uri "http://127.0.0.1:$SupersetPort/health" -UseBasicParsing -TimeoutSec 5
            if ($r.StatusCode -eq 200) { return }
        }
        catch {}
        Start-Sleep -Seconds 2
    }
    throw 'Superset health timeout'
}

Push-Location (Join-Path $PSScriptRoot '..')
try {
    if (Test-Path -LiteralPath $destination) { throw "Existing versioned bundle: $destination. Move it aside before regenerating." }
    New-Item -ItemType Directory -Path $bundleDir -Force | Out-Null
    Write-Host '=== 1. SOURCE: EXPORT FROM ISOLATED SUPERSET ==='
    $active=New-Stack 'source'
    D @active config --quiet
    D @active up -d --build superset
    Wait-Superset
    D @active run --rm --no-deps -T --entrypoint python superset-init /probe/s6b03_roundtrip.py source
    if (-not (Test-Path "$bundleDir/fleet-dashboards.zip")) { throw 'Native export missing' }
    D @active down --volumes
    $active=$null

    Write-Host '=== 2. TARGET: FRESH METADATA AND NEW SECRETS ==='
    $active=New-Stack 'restore'
    D @active config --quiet
    D @active up -d --build superset
    Wait-Superset
    D @active run --rm --no-deps -T --entrypoint python superset-init /probe/s6b03_roundtrip.py restore
    D @active down --volumes
    $active=$null

    Write-Host '=== 3. PUBLISH VALIDATED SECRET-FREE BUNDLE ==='
    Move-Item -LiteralPath "$bundleDir/fleet-dashboards.zip" -Destination $destination
    Get-FileHash -LiteralPath $destination -Algorithm SHA256
    Write-Host 'S6b.03 EXPORT IMPORT ACCEPTANCE PASSED' -ForegroundColor Green
}
catch {
    if ($active) {
        & docker @active ps -a
        & docker @active logs --tail 75 superset-init superset clickhouse-schema
    }
    throw
}
finally {
    try { if ($active) { D @active down --volumes } }
    finally {
        if (Test-Path -LiteralPath $bundleDir) { Remove-Item -LiteralPath $bundleDir -Recurse -Force }
        foreach ($name in $previous.Keys) {
            [Environment]::SetEnvironmentVariable($name,$previous[$name],'Process')
        }
        Pop-Location
    }
}
