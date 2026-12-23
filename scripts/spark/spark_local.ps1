<#
.SYNOPSIS
  Run a PySpark script of this project in local[2] mode inside a throwaway unigap/spark:3.5 container
  on streaming-network (reaches kafka-N:9092 and postgres:5432). Development mode (no YARN).
.EXAMPLE
  powershell -ExecutionPolicy Bypass -File .\scripts\spark\spark_local.ps1 tests/spark/check_late_data_dedup.py
#>
param([Parameter(Mandatory = $true)][string]$Script, [Parameter(ValueFromRemainingArguments = $true)]$Rest)
$ErrorActionPreference = 'Continue'
$Project = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
# Optional fixed container name (e.g. for the G5 restart test: docker kill <name>)
$nameArgs = @(); if ($env:SPARK_CONTAINER_NAME) { $nameArgs = @('--name', $env:SPARK_CONTAINER_NAME) }
# Optional master, e.g. local[4] (G6 comparison); run_local.sh defaults to local[2]
if ($env:SPARK_MASTER) { $nameArgs += @('-e', "SPARK_MASTER=$($env:SPARK_MASTER)") }
# Kafka / Postgres credentials for the driver (see .env.example)
$envFile = Join-Path $Project '.env'; if (Test-Path $envFile) { $nameArgs += @('--env-file', $envFile) }
docker run --rm @nameArgs --network streaming-network `
    -v "${Project}:/project" -v spark_lib:/home/spark/.ivy2 -v spark_data:/data `
    unigap/spark:3.5 bash /project/scripts/spark/run_local.sh $Script @Rest
exit $LASTEXITCODE
