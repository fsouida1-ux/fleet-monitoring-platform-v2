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
$compose = @('compose', '-p', $project, '-f', 'docker-compose.yml', '--env-file', '.env.example', '--profile', 'core')
$testEnv = @{
    POSTGRES_HOST = '127.0.0.1'
    POSTGRES_PORT = "$PostgresPort"
    POSTGRES_DB = 'fleet_ci'
    POSTGRES_USER = 'ci_user'
    POSTGRES_PASSWORD = 'ci-only-not-a-secret'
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
    Invoke-CheckedDocker @compose --profile tools config --quiet
    Invoke-CheckedDocker @compose --profile analytics config --quiet
    $coreServices = @(Invoke-CheckedDocker @compose config --services)
    $allServices = @(Invoke-CheckedDocker @compose --profile tools config --services)
    $expectedCore = @('postgres','kafka','kafka-init','metrics-aggregator','scheduled-jobs-core','processing-consumer','db-producer','gps-simulator','order-simulator')
    $expectedAll = $expectedCore + @('kafbat','metabase','historical-generator','fault-injector')
    if (Compare-Object ($expectedCore | Sort-Object) ($coreServices | Sort-Object)) {
        throw 'Unexpected core services.'
    }
    if (Compare-Object ($expectedAll | Sort-Object) ($allServices | Sort-Object)) {
        throw 'Unexpected core/tools services.'
    }
    $analyticsServices = @(Invoke-CheckedDocker @compose --profile analytics config --services)
    if (Compare-Object (($expectedCore + @('clickhouse','analytics-consumer','clickhouse-schema','scheduled-jobs-analytics')) | Sort-Object) ($analyticsServices | Sort-Object)) {
        throw 'Unexpected core/analytics services.'
    }
    Invoke-CheckedDocker @compose --profile analytics --profile bi config --quiet
    $biServices = @(Invoke-CheckedDocker @compose --profile analytics --profile bi config --services)
    if (Compare-Object (($analyticsServices + @('superset-init','superset')) | Sort-Object) ($biServices | Sort-Object)) {
        throw 'Unexpected core/analytics/bi services.'
    }
    Invoke-CheckedDocker @compose --profile cdc config --quiet
    $cdcServices = @(Invoke-CheckedDocker @compose --profile cdc config --services)
    if (Compare-Object (($expectedCore + @('cdc-init','kafka-connect')) | Sort-Object) ($cdcServices | Sort-Object)) {
        throw 'Unexpected core/CDC services.'
    }
    $started = $true
    Invoke-CheckedDocker @compose up -d --wait --wait-timeout 180 postgres

    # Copy only the SQL test files, not the local .env.
    $sqlTests = @(
        'test_outbox_initialization.sql',
        'test_schema_migration.sql',
        'prepare_v1_migration_fixture.sql',
        'check_v1_migration_fixture.sql',
        'snapshot_s201_before.sql',
        'check_s201_after.sql',
        'test_business_schema.sql',
        'test_orders_v2.sql',
        'snapshot_s202_before.sql',
        'check_s202_after.sql',
        'prepare_s203_fixture.sql',
        'snapshot_s203_before.sql',
        'check_s203_after.sql',
        'snapshot_s302_before.sql',
        'check_s302_after.sql',
        'snapshot_s303_before.sql',
        'check_s303_after.sql',
        'check_s303_restore.sql',
        'test_processed_event_groups.sql',
        'snapshot_s304_before.sql',
        'check_s304_after.sql',
        'snapshot_s305_before.sql',
        'check_s305_after.sql',
        'test_pipeline_metrics.sql'
    )
    foreach ($file in $sqlTests) {
        Invoke-CheckedDocker @compose cp "tests/integration/$file" "postgres:/tmp/$file"
    }

    $psql = @('exec', '-T', 'postgres', 'psql', '-X', '-U', $env:POSTGRES_USER, '-v', 'ON_ERROR_STOP=1')

    Write-Host 'Testing fresh database initialization and Outbox'
    Invoke-CheckedDocker @compose @psql -d fleet_ci -f /tmp/test_outbox_initialization.sql -f /tmp/test_orders_v2.sql -f /tmp/test_processed_event_groups.sql -f /tmp/test_pipeline_metrics.sql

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

    # Back up the representative post-012 database, then test 013 and restore.
    Write-Host 'Backing up and applying 013 to representative post-012 database'
    Invoke-CheckedDocker @compose exec -T postgres pg_dump -U $env:POSTGRES_USER -d fleet_ci_v1 -Fc -f /tmp/pre013.dump
    Invoke-CheckedDocker @compose @psql -d fleet_ci_v1 -f /tmp/snapshot_s201_before.sql -f /docker-entrypoint-initdb.d/013_enrich_business_schema.sql -f /tmp/check_s201_after.sql -f /tmp/test_business_schema.sql -f /tmp/check_v1_migration_fixture.sql -f /tmp/test_schema_migration.sql

    Write-Host 'Restoring the pre-013 backup into a separate disposable database'
    Invoke-CheckedDocker @compose exec -T postgres createdb -U $env:POSTGRES_USER fleet_ci_pre013_restore
    Invoke-CheckedDocker @compose exec -T postgres pg_restore -U $env:POSTGRES_USER --exit-on-error -d fleet_ci_pre013_restore /tmp/pre013.dump
    Invoke-CheckedDocker @compose @psql -d fleet_ci_pre013_restore -c 'DO $$ BEGIN IF to_regclass(''public.merchants'') IS NOT NULL OR to_regclass(''public.zones'') IS NOT NULL OR EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=''public'' AND table_name=''orders'' AND column_name=''merchant_id'') THEN RAISE EXCEPTION ''Restore is not pre-013''; END IF; END $$;' -f /tmp/check_v1_migration_fixture.sql -f /tmp/test_schema_migration.sql

    Write-Host 'Backing up and applying 014 to the post-013 fixture'
    Invoke-CheckedDocker @compose exec -T postgres pg_dump -U $env:POSTGRES_USER -d fleet_ci_v1 -Fc -f /tmp/pre014.dump
    Invoke-CheckedDocker @compose @psql -d fleet_ci_v1 -f /tmp/snapshot_s202_before.sql -f /docker-entrypoint-initdb.d/014_orders_contract_v2.sql -f /tmp/check_s202_after.sql -f /tmp/test_orders_v2.sql

    Write-Host 'Restoring the pre-014 backup into a separate disposable database'
    Invoke-CheckedDocker @compose exec -T postgres createdb -U $env:POSTGRES_USER fleet_ci_pre014_restore
    Invoke-CheckedDocker @compose exec -T postgres pg_restore -U $env:POSTGRES_USER --exit-on-error -d fleet_ci_pre014_restore /tmp/pre014.dump
    Invoke-CheckedDocker @compose @psql -d fleet_ci_pre014_restore -c 'DO $$ BEGIN IF to_regclass(''public.order_status_history'') IS NOT NULL OR EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name=''orders'' AND column_name=''legacy_order'') THEN RAISE EXCEPTION ''Restore is not pre-014''; END IF; END $$;' -f /tmp/check_v1_migration_fixture.sql -f /tmp/test_schema_migration.sql -f /tmp/test_business_schema.sql

    Write-Host 'Backing up and applying 015 to the post-014 fixture'
    Invoke-CheckedDocker @compose @psql -d fleet_ci_v1 -f /tmp/prepare_s203_fixture.sql
    Invoke-CheckedDocker @compose exec -T postgres pg_dump -U $env:POSTGRES_USER -d fleet_ci_v1 -Fc -f /tmp/pre015.dump
    Invoke-CheckedDocker @compose @psql -d fleet_ci_v1 -f /tmp/snapshot_s203_before.sql -f /docker-entrypoint-initdb.d/015_gps_current.sql -f /tmp/check_s203_after.sql -f /tmp/test_orders_v2.sql

    Write-Host 'Restoring the pre-015 backup into a separate disposable database'
    Invoke-CheckedDocker @compose exec -T postgres createdb -U $env:POSTGRES_USER fleet_ci_pre015_restore
    Invoke-CheckedDocker @compose exec -T postgres pg_restore -U $env:POSTGRES_USER --exit-on-error -d fleet_ci_pre015_restore /tmp/pre015.dump
    Invoke-CheckedDocker @compose @psql -d fleet_ci_pre015_restore -c 'DO $$ BEGIN IF to_regclass(''public.driver_positions_current'') IS NOT NULL OR (SELECT count(*) FROM driver_positions) <> 3 OR (SELECT count(*) FROM alerts) <> 1 OR (SELECT count(*) FROM driver_metrics) <> 1 THEN RAISE EXCEPTION ''Restore is not pre-015''; END IF; END $$;' -f /tmp/test_orders_v2.sql

    Write-Host 'Backing up and applying 016 to the post-015 fixture'
    Invoke-CheckedDocker @compose @psql -d fleet_ci_v1 -f /tmp/snapshot_s302_before.sql
    Invoke-CheckedDocker @compose exec -T postgres pg_dump -U $env:POSTGRES_USER -d fleet_ci_v1 -Fc -f /tmp/pre016.dump
    Invoke-CheckedDocker @compose @psql -d fleet_ci_v1 -f /docker-entrypoint-initdb.d/016_dlq_trace.sql -f /tmp/check_s302_after.sql

    Write-Host 'Restoring the pre-016 backup'
    Invoke-CheckedDocker @compose exec -T postgres createdb -U $env:POSTGRES_USER fleet_ci_pre016_restore
    Invoke-CheckedDocker @compose exec -T postgres pg_restore -U $env:POSTGRES_USER --exit-on-error -d fleet_ci_pre016_restore /tmp/pre016.dump
    Invoke-CheckedDocker @compose @psql -d fleet_ci_pre016_restore -c 'DO $$ BEGIN IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=''public'' AND table_name=''invalid_events'' AND column_name=''consumer_group'') OR NOT EXISTS (SELECT 1 FROM invalid_events WHERE event_id=''s302-historical-rejection'' AND raw_payload->>''legacy'' = ''true'') THEN RAISE EXCEPTION ''Restore is not pre-016''; END IF; END $$;'

    Write-Host 'Backing up and applying 017 to the post-016 fixture'
    Invoke-CheckedDocker @compose @psql -d fleet_ci_v1 -f /tmp/snapshot_s303_before.sql
    Invoke-CheckedDocker @compose exec -T postgres pg_dump -U $env:POSTGRES_USER -d fleet_ci_v1 -Fc -f /tmp/pre017.dump
    Invoke-CheckedDocker @compose @psql -d fleet_ci_v1 -f /docker-entrypoint-initdb.d/017_processed_events_groups.sql -f /tmp/check_s303_after.sql -f /tmp/test_processed_event_groups.sql

    Write-Host 'Restoring the pre-017 backup'
    Invoke-CheckedDocker @compose exec -T postgres createdb -U $env:POSTGRES_USER fleet_ci_pre017_restore
    Invoke-CheckedDocker @compose exec -T postgres pg_restore -U $env:POSTGRES_USER --exit-on-error -d fleet_ci_pre017_restore /tmp/pre017.dump
    Invoke-CheckedDocker @compose @psql -d fleet_ci_pre017_restore -f /tmp/check_s303_restore.sql

    Write-Host 'Backing up and applying 018 to the post-017 fixture'
    Invoke-CheckedDocker @compose exec -T postgres pg_dump -U $env:POSTGRES_USER -d fleet_ci_v1 -Fc -f /tmp/pre018.dump
    Invoke-CheckedDocker @compose @psql -d fleet_ci_v1 -f /tmp/snapshot_s304_before.sql -f /docker-entrypoint-initdb.d/018_operational_alerts.sql -f /tmp/check_s304_after.sql

    Write-Host 'Restoring the pre-018 backup'
    Invoke-CheckedDocker @compose exec -T postgres createdb -U $env:POSTGRES_USER fleet_ci_pre018_restore
    Invoke-CheckedDocker @compose exec -T postgres pg_restore -U $env:POSTGRES_USER --exit-on-error -d fleet_ci_pre018_restore /tmp/pre018.dump
    Invoke-CheckedDocker @compose @psql -d fleet_ci_pre018_restore -c 'DO $$ BEGIN IF to_regclass(''public.alert_state_changes'') IS NOT NULL OR EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=''public'' AND table_name=''alerts'' AND column_name=''alert_id'') OR (SELECT count(*) FROM alerts) <> 1 THEN RAISE EXCEPTION ''Restore is not pre-018''; END IF; END $$;'

    Write-Host 'Backing up and applying 019 to the post-018 fixture'
    Invoke-CheckedDocker @compose exec -T postgres pg_dump -U $env:POSTGRES_USER -d fleet_ci_v1 -Fc -f /tmp/pre019.dump
    Invoke-CheckedDocker @compose @psql -d fleet_ci_v1 -f /tmp/snapshot_s305_before.sql -f /docker-entrypoint-initdb.d/019_pipeline_metrics.sql -f /tmp/check_s305_after.sql -f /tmp/test_pipeline_metrics.sql

    Write-Host 'Restoring the pre-019 backup'
    Invoke-CheckedDocker @compose exec -T postgres createdb -U $env:POSTGRES_USER fleet_ci_pre019_restore
    Invoke-CheckedDocker @compose exec -T postgres pg_restore -U $env:POSTGRES_USER --exit-on-error -d fleet_ci_pre019_restore /tmp/pre019.dump
    Invoke-CheckedDocker @compose @psql -d fleet_ci_pre019_restore -c 'DO $$ BEGIN IF to_regclass(''technical.pipeline_metrics'') IS NOT NULL OR to_regclass(''public.alert_state_changes'') IS NULL OR (SELECT count(*) FROM alerts) <> 1 THEN RAISE EXCEPTION ''Restore is not pre-019''; END IF; END $$;'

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
