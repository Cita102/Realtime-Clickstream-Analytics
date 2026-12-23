<#
.SYSTEM
  One isolated benchmark run on YARN (assessment §9.2 protocol: fresh checkpoint + truncated tables per run):
  reset_experiment (HDFS) -> submit a fresh pipeline -> wait for 5 queries -> replay -> wait for idle stop (drained)
  -> bench/summarize.py. No anomalies; in-pipeline latency read off (pooled latency is computed offline).
.EXAMPLE
  powershell -File .\bench\fresh_run.ps1 -Experiment g8_top_r1 -Prev g8_e4 -Rate 3200 -Seed 401 -Exp E4_top_rep -Label "rep 1"
#>
param([string]$Experiment, [string]$Prev, [int]$Rate, [int]$Seconds = 180, [int]$Seed, [int]$TriggerS = 10,
      [string]$Exp, [string]$Label, [int]$IdleStopS = 60, [int]$LatencyEvery = 0)
$ErrorActionPreference = 'Continue'
$env:PYTHONIOENCODING = 'utf-8'
$P = Split-Path -Parent $PSScriptRoot
Set-Location $P
$py = Join-Path $P '.venv\Scripts\python.exe'
$logs = Join-Path $P 'docs\progress\G8_logs'
New-Item -ItemType Directory -Force (Join-Path $P "runs\$Experiment") | Out-Null

"[$(Get-Date -Format T)] reset $Prev -> $Experiment"
& $py -m clickstream.reset_experiment $Prev --new $Experiment --fs hdfs 2>&1 | Select-String 'registered|Deleted|refusing|reset done'

$env:SPARK_CONTAINER_NAME = "g8-$Experiment" -replace '_', '-'
$env:EXECUTORS = '2'; $env:EXEC_CORES = '2'; $env:EXEC_MEM = '1g'
$pipeLog = Join-Path $logs "pipeline_$Experiment.log"
$job = Start-Job -ScriptBlock {
    param($P, $exp, $trig, $idle, $log, $name, $lat)
    Set-Location $P
    $env:SPARK_CONTAINER_NAME = $name; $env:EXECUTORS = '2'; $env:EXEC_CORES = '2'; $env:EXEC_MEM = '1g'
    powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\spark\spark_yarn.ps1 spark_jobs/pipeline_job.py `
        --checkpoint-root "hdfs://namenode/user/spark/checkpoints/$exp" --progress-out "/project/runs/$exp/spark_progress.jsonl" `
        --starting-offsets latest --latency-every $lat --trigger-s $trig --idle-stop-s $idle --max-runtime-s 3600 *> $log
} -ArgumentList $P, $Experiment, $TriggerS, $IdleStopS, $pipeLog, $env:SPARK_CONTAINER_NAME, $LatencyEvery

$prog = Join-Path $P "runs\$Experiment\spark_progress.jsonl"
$deadline = (Get-Date).AddMinutes(7)
do {
    Start-Sleep -Seconds 5
    $n = 0
    if (Test-Path $prog) { $n = @(Get-Content $prog | ForEach-Object { ($_ | ConvertFrom-Json).query } | Sort-Object -Unique).Count }
} until ($n -ge 5 -or (Get-Date) -gt $deadline)
"[$(Get-Date -Format T)] pipeline ready: $n queries"
if ($n -lt 5) { "pipeline not ready, aborting"; exit 1 }

$out = Join-Path $logs "replay_$Experiment.txt"
$countArgs = @('--count', ($Rate * $Seconds)); if ($Seconds -eq 0) { $countArgs = @() }   # -Seconds 0 = one full pass of the file
& $py -m clickstream.kafka.replay @countArgs --rate $Rate --seed $Seed --experiment $Experiment *> $out
$run = (Select-String -Path $out -Pattern '"run_id": "([^"]+)"' | Select-Object -Last 1).Matches.Groups[1].Value
"[$(Get-Date -Format T)] replay done: run $run"

Wait-Job $job -Timeout 1800 | Out-Null
"[$(Get-Date -Format T)] pipeline stopped: " + ((Select-String -Path $pipeLog -Pattern 'PIPE\|stop' | Select-Object -Last 1).Line)

# settings go through a FILE: PowerShell 5.1 mangles embedded double quotes in native-command arguments
$sf = Join-Path $P "runs\$Experiment\settings.json"
@{ master = 'yarn client'; executors = 2; executor_cores = 2; executor_memory = '1g'; maxOffsetsPerTrigger = $null;
   checkpoints = 'hdfs (fresh per run)'; queries = 5; anomalies = 'none'; latency_every = $LatencyEvery } |
    ConvertTo-Json | Set-Content -Path $sf -Encoding ascii
& $py -m bench.summarize --exp $Exp --run "runs\$run\run_summary.json" --trigger-s $TriggerS --label $Label --settings "@$sf" 2>&1 | Select-Object -Last 3
