# S3.01: real Kafka capability probe with its own disposable broker/volume.
param([ValidateRange(1024,65535)][int]$KafkaPort = 39092)
$ErrorActionPreference = 'Stop'
$project = 'fleet-s301-' + [guid]::NewGuid().ToString('N').Substring(0,12)
$compose = @('compose','-p',$project,'-f','docker-compose.yml','--env-file','.env.example','--profile','core','--profile','tools')
$settings = @{
    KAFKA_PORT = "$KafkaPort"
    POSTGRES_DB = 'fleet_s301'
    POSTGRES_USER = 'test_user'
    POSTGRES_PASSWORD = 'qualification-only-not-a-secret'
}
$previous = @{}
$started = $false
function D {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker command failed: $LASTEXITCODE" }
}
Push-Location (Join-Path $PSScriptRoot '..')
try {
    foreach ($key in $settings.Keys) {
        $previous[$key] = [Environment]::GetEnvironmentVariable($key,'Process')
        [Environment]::SetEnvironmentVariable($key,$settings[$key],'Process')
    }
    Write-Host "=== 1. ISOLATED BROKER: $project ==="
    D @compose config --quiet
    $started = $true
    D @compose up -d --wait --wait-timeout 180 kafka
    Write-Host '=== 2. BUILD CLIENT FROM LOCKED DEPENDENCIES ==='
    D @compose build historical-generator
    Write-Host '=== 3. QUALIFY KAFKA CLIENT ==='
    D @compose run --rm --no-deps -T --entrypoint python historical-generator kafka_qualification.py
    Write-Host 'S3.01 QUALIFICATION PASSED' -ForegroundColor Green
}
catch {
    if ($started) {
        & docker @compose logs --tail 60 kafka
        & docker @compose ps -a
    }
    throw
}
finally {
    try {
        if ($started) {
            Write-Host "=== 4. CLEANUP ONLY $project ==="
            D @compose down --volumes
        }
    }
    finally {
        foreach ($key in $previous.Keys) {
            [Environment]::SetEnvironmentVariable($key,$previous[$key],'Process')
        }
        Pop-Location
    }
}
