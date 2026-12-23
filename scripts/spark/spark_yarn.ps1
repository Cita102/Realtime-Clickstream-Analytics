<#
.SYNOPSIS
  Submit a PySpark script of this project to YARN (course cluster) from a throwaway driver container.
  Env (optional): SPARK_CONTAINER_NAME, EXECUTORS (2), EXEC_CORES (2), EXEC_MEM (1g).
.EXAMPLE
  $env:SPARK_CONTAINER_NAME='spark-demo'; powershell -File .\scripts\spark\spark_yarn.ps1 spark_jobs/pipeline_job.py --checkpoint-root hdfs://namenode/user/spark/checkpoints/x ...
#>
param([Parameter(Mandatory = $true)][string]$Script, [Parameter(ValueFromRemainingArguments = $true)]$Rest)
$ErrorActionPreference = 'Continue'
$Project = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
# the course lab's spark/ folder (hadoop-conf); like start_stack.ps1, LAB_DIR overrides it when the repo is cloned elsewhere
$SparkDir = Split-Path -Parent $Project
if ($env:LAB_DIR) { $SparkDir = Join-Path (Resolve-Path $env:LAB_DIR).Path 'spark' }
$extra = @()
if ($env:SPARK_CONTAINER_NAME) { $extra += @('--name', $env:SPARK_CONTAINER_NAME) }
# Kafka / Postgres credentials for the driver (see .env.example)
$envFile = Join-Path $Project '.env'; if (Test-Path $envFile) { $extra += @('--env-file', $envFile) }
foreach ($v in 'EXECUTORS', 'EXEC_CORES', 'EXEC_MEM') { $val = [Environment]::GetEnvironmentVariable($v); if ($val) { $extra += @('-e', "$v=$val") } }
docker run --rm @extra --network streaming-network `
    -v "${Project}:/project" -v "${SparkDir}:/spark:ro" -v spark_lib:/home/spark/.ivy2 `
    unigap/spark:3.5 bash /project/scripts/spark/run_yarn.sh $Script @Rest
exit $LASTEXITCODE
