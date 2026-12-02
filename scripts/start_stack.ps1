<#
.SYNOPSIS
  The one safe way to start the course stack for this project.

  - Explicit compose project names (-p) so compose reuses the existing volumes instead of creating empty ones.
  - Before each `up`, the resolved volume names are compared with the expected ones; any mismatch aborts.
  - Service-scoped starts only: no akhq, no adminer (its container name clashes with an unrelated old container).
  - Kafka always starts with infra/kafka.override.yml (retention -1, 512 MB heap).
  - Order: MongoDB, Kafka, Postgres, Hadoop.

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File .\scripts\start_stack.ps1             # everything
  powershell -ExecutionPolicy Bypass -File .\scripts\start_stack.ps1 -NoHadoop   # local[*] development
  powershell -ExecutionPolicy Bypass -File .\scripts\start_stack.ps1 -Dashboard  # + Streamlit on http://localhost:8501
#>
param(
    [switch]$NoHadoop,
    [switch]$NoMongo,
    [switch]$Dashboard
)
# 'Continue', not 'Stop': in Windows PowerShell 5.1 a native command's redirected stderr becomes an ErrorRecord,
# and with 'Stop' the first stderr line would throw (e.g. inside the HDFS retry loop while the namenode is still
# starting). Every native call below is checked explicitly with $LASTEXITCODE instead.
$ErrorActionPreference = 'Continue'
$Project = Split-Path -Parent $PSScriptRoot                       # ...\spark\99-project
$Lab     = (Resolve-Path (Join-Path $Project '..\..')).Path       # course lab root (compose files)
if ($env:LAB_DIR) { $Lab = (Resolve-Path $env:LAB_DIR).Path }     # override when the repo is cloned elsewhere

# `docker version` (not `docker info`): with an unreachable engine, `docker info --format` still exits 0.
$server = docker version --format '{{.Server.Version}}' 2>$null
if ($LASTEXITCODE -ne 0 -or -not $server) {
    Write-Host 'Docker engine is not reachable. Start Docker Desktop and wait for "Engine running", then re-run.'
    exit 1
}

# Warn (don't stop) about unrelated containers that clash on 8088 / 9870 / 5432 / 8080.
$clash = docker ps --format '{{.Names}}' | Where-Object { $_ -match '^(adminer|namenode|datanode|timescaledb|spark-master|spark-worker-\d+)$' }
foreach ($c in $clash) {
    Write-Host "WARNING: unrelated container '$c' is running and may hold a port the course stack needs. Stop it with: docker stop $c"
}

if (-not (docker network ls --format '{{.Name}}' | Where-Object { $_ -eq 'streaming-network' })) {
    docker network create streaming-network --driver bridge
}

# name, compose files, services, expected volume names (key in compose file -> real Docker volume name)
$stacks = @(
    @{ P = 'project_01'; F = @("$Lab\kafka\project_01\docker-compose.yml"); S = @('mongodb')
       V = @{ mongo_data = 'project_01_mongo_data' }; Skip = [bool]$NoMongo },
    @{ P = 'kafka'; F = @("$Lab\kafka\00-setup\kafka\docker-compose.yml", "$Project\infra\kafka.override.yml")
       S = @('kafka-0', 'kafka-1', 'kafka-2')
       V = @{ kafka_data_0 = 'kafka_kafka_data_0'; kafka_data_1 = 'kafka_kafka_data_1'; kafka_data_2 = 'kafka_kafka_data_2' }; Skip = $false },
    @{ P = 'postgres'; F = @("$Lab\postgres\00-setup\postgres\docker-compose.yml"); S = @('postgres')
       V = @{ postgres_data = 'postgres_postgres_data' }; Skip = $false },
    @{ P = 'hadoop'; F = @("$Lab\hadoop\00-setup\hadoop\docker-compose.yml")
       S = @('namenode', 'datanode1', 'resourcemanager', 'nodemanager1')
       V = @{ namenode_data = 'hadoop_namenode_data'; datanode1_data = 'hadoop_datanode1_data'
              resourcemanager_data = 'hadoop_resourcemanager_data'; nodemanager1_data = 'hadoop_nodemanager1_data' }
       Skip = [bool]$NoHadoop }
)

foreach ($s in $stacks) {
    if ($s.Skip) { "--- $($s.P): skipped"; continue }
    $fargs = @('-p', $s.P) + ($s.F | ForEach-Object { '-f', $_ })
    $cfg = (docker compose @fargs config --format json) | ConvertFrom-Json
    if ($LASTEXITCODE -ne 0) { throw "compose config failed for $($s.P)" }
    foreach ($k in $s.V.Keys) {
        $resolved = $cfg.volumes.$k.name
        "--- $($s.P): volume $k -> $resolved (expected $($s.V[$k]))"
        if ($resolved -ne $s.V[$k]) { throw "Volume name mismatch for $($s.P)/$k. Aborting before 'up'." }
    }
    docker compose @fargs up -d @($s.S)
    if ($LASTEXITCODE -ne 0) { throw "compose up failed for $($s.P)" }
}

if (-not $NoHadoop) {
    'Waiting for HDFS to leave safe mode...'
    $nn = docker ps --format '{{.Names}}' | Where-Object { $_ -match 'namenode' -and $_ -match '^hadoop-' } | Select-Object -First 1
    # The namenode RPC port opens some seconds after the container starts: retry until safe mode is off.
    $ok = $false
    for ($i = 1; $i -le 24 -and -not $ok; $i++) {
        $r = docker exec $nn hdfs dfsadmin -safemode get 2>$null
        if ($LASTEXITCODE -eq 0 -and $r -match 'Safe mode is OFF') { $ok = $true }
        else { "  attempt ${i}: HDFS not ready (exit $LASTEXITCODE), retrying in 5 s"; Start-Sleep -Seconds 5 }
    }
    if (-not $ok) { throw 'HDFS did not leave safe mode within 120 s.' }
    'HDFS safe mode is OFF'
    docker exec $nn bash -c 'hdfs dfs -mkdir -p /user/spark && hdfs dfs -chown -R spark:spark /user/spark && hdfs dfs -ls /user/'
    if ($LASTEXITCODE -ne 0) { throw 'Could not create /user/spark on HDFS.' }
}
docker ps --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'

if ($Dashboard) {
    # Streamlit runs on the host (project venv), detached, bound to localhost only. Skipped if 8501 is already in use.
    if (Get-NetTCPConnection -LocalPort 8501 -State Listen -ErrorAction SilentlyContinue) {
        'Dashboard: port 8501 already in use (already running?): http://localhost:8501'
    } else {
        $logs = Join-Path $Project 'docs\progress\dashboard_logs'
        New-Item -ItemType Directory -Force $logs | Out-Null
        # Through cmd /c with plain Start-Process (ShellExecute): no handles are inherited. With -Redirect* the
        # detached Streamlit inherited the caller's stdout pipe, so `start_stack.ps1 ... | Select-String` never returned.
        $st = Join-Path $Project '.venv\Scripts\streamlit.exe'
        $cmdline = "/c `"`"$st`" run dashboard\app.py --server.port 8501 --server.address localhost --server.headless true " +
                   "--browser.gatherUsageStats false > `"$logs\streamlit_out.txt`" 2> `"$logs\streamlit_err.txt`"`""
        $p = Start-Process -FilePath cmd.exe -ArgumentList $cmdline -WorkingDirectory $Project -WindowStyle Hidden -PassThru
        $ok = $false
        for ($i = 0; $i -lt 30 -and -not $ok; $i++) {
            try { $ok = (Invoke-WebRequest -UseBasicParsing http://127.0.0.1:8501/_stcore/health -TimeoutSec 2).Content -eq 'ok' }
            catch { Start-Sleep -Seconds 1 }
        }
        "Dashboard: pid $($p.Id), healthy=$ok -> http://localhost:8501"
    }
}
