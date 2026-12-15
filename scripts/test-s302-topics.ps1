# S3.02 DLQ topic creation/re-execution. No operational volumes.
param([ValidateRange(1024,65535)][int]$KafkaPort = 39093)
$ErrorActionPreference = 'Stop'
$project = 'fleet-s302-topics-' + [guid]::NewGuid().ToString('N').Substring(0,12)
$compose = @('compose','-p',$project,'-f','docker-compose.yml','--env-file','.env.example','--profile','core')
$settings = @{
    KAFKA_PORT = "$KafkaPort"
    POSTGRES_DB = 'fleet_s302'
    POSTGRES_USER = 'test_user'
    POSTGRES_PASSWORD = 'topic-test-only-not-a-secret'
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
    Write-Host '=== 2. CREATE AND VALIDATE TOPICS ==='
    D @compose run --rm --no-deps -T kafka-init
    Write-Host '=== 3. RE-RUN (IDEMPOTENT INITIALIZATION) ==='
    D @compose run --rm --no-deps -T kafka-init
    Write-Host 'S3.02 DLQ TOPICS PASS' -ForegroundColor Green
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
