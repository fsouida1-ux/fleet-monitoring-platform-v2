param(
    [ValidateRange(1, 65535)]
    [int]$PostgresPort = 15435
)

$ErrorActionPreference = 'Stop'

function Invoke-CheckedDocker {
    & docker @args
    if ($LASTEXITCODE -ne 0) {
        throw "Docker command failed (exit $LASTEXITCODE)."
    }
}

# Unique Compose project: never use the developer's historical volumes.
$project = 'fleet-ci-' + [guid]::NewGuid().ToString('N').Substring(0, 12)
$compose = @('compose', '-p', $project, '-f', 'docker-compose.yml', '--env-file', '.env.example')
$testEnv = @{
    POSTGRES_HOST = '127.0.0.1'
    POSTGRES_PORT = "$PostgresPort"
    POSTGRES_DB = 'fleet_ci'
    POSTGRES_USER = 'ci_user'
    POSTGRES_PASSWORD = 'ci-only-not-a-secret'
    GPS_SPEED_THRESHOLD_KMH = '120'
}
$previousEnv = @{}
$started = $false
Push-Location (Join-Path $PSScriptRoot '..')
try {
    foreach ($key in $testEnv.Keys) {
        $previousEnv[$key] = [Environment]::GetEnvironmentVariable($key, 'Process')
        [Environment]::SetEnvironmentVariable($key, $testEnv[$key], 'Process')
    }

    Write-Host "Validating Compose; isolated project: $project"
    Invoke-CheckedDocker @compose config --quiet
    $started = $true
    Invoke-CheckedDocker @compose up -d --wait --wait-timeout 180 postgres

    # Copy only the four existing SQL test files, not the local .env.
    $sqlTests = @(
        'test_outbox_initialization.sql',
        'test_schema_migration.sql',
        'prepare_v1_migration_fixture.sql',
        'check_v1_migration_fixture.sql'
    )
    foreach ($file in $sqlTests) {
        Invoke-CheckedDocker @compose cp "tests/integration/$file" "postgres:/tmp/$file"
    }

    $psql = @('exec', '-T', 'postgres', 'psql', '-X', '-U', $env:POSTGRES_USER, '-v', 'ON_ERROR_STOP=1')

    Write-Host 'Testing fresh database initialization and Outbox'
    Invoke-CheckedDocker @compose @psql -d fleet_ci -f /tmp/test_outbox_initialization.sql -f /tmp/test_schema_migration.sql

    Write-Host 'Running Python integration tests against fresh database'
    & python -m pytest tests/integration -v
    if ($LASTEXITCODE -ne 0) {
        throw "Integration tests failed (exit $LASTEXITCODE)."
    }

    # Same disposable server, different database. Rebuild V1 before 012.
    Write-Host 'Rebuilding representative V1 database'
    Invoke-CheckedDocker @compose exec -T postgres createdb -U $env:POSTGRES_USER fleet_ci_v1
    Invoke-CheckedDocker @compose @psql -d fleet_ci_v1 -c "ALTER DATABASE fleet_ci_v1 SET timezone TO 'UTC';"
    $legacyScripts = @(Get-ChildItem infrastructure/postgres -File -Filter '*.sql' |
        Where-Object { $_.Name -match '^(00[1-9]|01[01])_' } |
        Sort-Object Name)
    if ($legacyScripts.Count -ne 10) {
        throw 'Unexpected V1 initialization script inventory; review the migration fixture.'
    }
    foreach ($file in $legacyScripts) {
        Invoke-CheckedDocker @compose @psql -d fleet_ci_v1 -f "/docker-entrypoint-initdb.d/$($file.Name)"
    }

    Write-Host 'Applying and checking V1 migration'
    Invoke-CheckedDocker @compose @psql -d fleet_ci_v1 -f /tmp/prepare_v1_migration_fixture.sql
    Invoke-CheckedDocker @compose @psql -d fleet_ci_v1 -v historical_tz=UTC -f /docker-entrypoint-initdb.d/012_migrate_schema_v2.sql -f /tmp/check_v1_migration_fixture.sql -f /tmp/test_schema_migration.sql

    Write-Host 'PostgreSQL regression checks passed.'
}
finally {
    try {
        if ($started) {
            # Only the randomly named test project is removed.
            Invoke-CheckedDocker @compose down --volumes
        }
    }
    finally {
        foreach ($key in $previousEnv.Keys) {
            [Environment]::SetEnvironmentVariable($key, $previousEnv[$key], 'Process')
        }
        Pop-Location
    }
}
