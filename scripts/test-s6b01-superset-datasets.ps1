# Isolated Superset API/dataset acceptance. No Kafka or simulators needed.
param([int]$PostgresPort=25460, [int]$SupersetPort=28089)
$ErrorActionPreference='Stop'
$project='fleet-s6b01-bi-' + [guid]::NewGuid().ToString('N').Substring(0,10)
$compose=@('compose','-p',$project,'-f','docker-compose.yml','-f','tools/superset/s6b01.compose.override.yml','--env-file','.env.example',
    '--profile','core','--profile','analytics','--profile','bi')
$settings=@{
    POSTGRES_DB='fleet_s6b01_bi'; POSTGRES_USER='test_user'
    POSTGRES_PASSWORD=[guid]::NewGuid().ToString('N')
    POSTGRES_PORT="$PostgresPort"; SUPERSET_PORT="$SupersetPort"
    SUPERSET_SECRET_KEY=([guid]::NewGuid().ToString('N')+[guid]::NewGuid().ToString('N'))
    SUPERSET_META_PASSWORD=[guid]::NewGuid().ToString('N')
    SUPERSET_ADMIN_USERNAME='fleet_test_admin'
    SUPERSET_ADMIN_PASSWORD=[guid]::NewGuid().ToString('N')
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
    D @compose up -d --build superset
    Write-Host '=== 2. HEALTH AND METADATA ISOLATION ==='
    $until=(Get-Date).AddSeconds(180)
    $healthy=$false
    while ((Get-Date) -lt $until) {
        try {
            $r=Invoke-WebRequest -Uri "http://127.0.0.1:$SupersetPort/health" -UseBasicParsing -TimeoutSec 5
            if ($r.StatusCode -eq 200) { $healthy=$true; break }
        }
        catch {}
        Start-Sleep -Seconds 2
    }
    if (-not $healthy) { throw 'Superset health timeout' }
    $login=Invoke-WebRequest -Uri "http://127.0.0.1:$SupersetPort/login/" -UseBasicParsing -TimeoutSec 10
    if ($login.StatusCode -ne 200) { throw 'Login page unavailable' }
    Write-Host 'PASS: HTTP health and login page'
    $identity=D @compose exec -T postgres psql -U test_user -d fleet_s6b01_bi -At -v ON_ERROR_STOP=1 -c "SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname='superset_meta'"
    if ($identity -ne 'fleet_superset') { throw 'Unexpected metadata owner' }
    $privilege=D @compose exec -T postgres psql -U test_user -d fleet_s6b01_bi -At -v ON_ERROR_STOP=1 -c "SELECT has_table_privilege('fleet_superset','public.orders','SELECT')"
    if ($privilege -ne 'f') { throw 'Metadata role can read operational orders' }
    $adminQuery="SELECT count(*) FROM ab_user WHERE username='fleet_test_admin'"
    $admin=D @compose exec -T postgres psql -U test_user -d superset_meta -At -v ON_ERROR_STOP=1 -c $adminQuery
    if ($admin -ne '1') { throw 'Expected one local admin' }
    Write-Host 'PASS: dedicated metadata owner, operational SELECT denied, initial admin exists'
    Write-Host '=== 3. RE-RUN INITIALIZATION ==='
    D @compose run --rm --no-deps -T superset-init
    $admin=D @compose exec -T postgres psql -U test_user -d superset_meta -At -v ON_ERROR_STOP=1 -c $adminQuery
    if ($admin -ne '1') { throw 'Admin duplicated or missing' }
    Write-Host 'PASS: metadata initialization is idempotent'
    Write-Host '=== 4. SUPERSET API AND SQL LAB DATASETS ==='
    D @compose run --rm --no-deps -T --entrypoint python superset-init /probe/s6b01_acceptance.py
    Write-Host 'S6b.01 SUPERSET DATASETS PASSED' -ForegroundColor Green
}
catch {
    if ($started) {
        & docker @compose ps -a
        & docker @compose logs --tail 75 superset-init superset clickhouse-schema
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
