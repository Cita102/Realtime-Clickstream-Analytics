<#
.SYNOPSIS
  Recovery on YARN (benchmark E5): live anomaly replay, kill the Spark driver mid-run, resubmit on the SAME HDFS checkpoints,
  then measure downtime / catch-up (bench/recovery_metrics.py) and reconcile exactly (clickstream/reconcile.py).
.EXAMPLE
  powershell -File .\bench\recovery_test.ps1 -Experiment recovery_1 -Prev demo
#>
param([string]$Experiment, [string]$Prev, [int]$Rate = 200, [int]$Seconds = 240, [int]$Seed = 601,
      [int]$KillAfterS = 80, [int]$OutageS = 30)
$ErrorActionPreference = 'Continue'
$env:PYTHONIOENCODING = 'utf-8'
$P = Split-Path -Parent $PSScriptRoot
Set-Location $P
$py = Join-Path $P '.venv\Scripts\python.exe'
$logs = Join-Path $P 'runs\logs'
New-Item -ItemType Directory -Force (Join-Path $P "runs\$Experiment"), $logs | Out-Null
$name = 'recovery-test-driver'
$maxOffsets = [int]($Rate * 30 / 3)     # catch-up rule: avg_rate x trigger_wait_s / 3

function Start-Pipeline($part) {
    Start-Job -ScriptBlock {
        param($P, $exp, $log, $name, $mo)
        Set-Location $P
        $env:SPARK_CONTAINER_NAME = $name; $env:EXECUTORS = '2'; $env:EXEC_CORES = '2'; $env:EXEC_MEM = '1g'
        powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\spark\spark_yarn.ps1 spark_jobs/pipeline_job.py `
            --checkpoint-root "hdfs://namenode/user/spark/checkpoints/$exp" --progress-out "/project/runs/$exp/spark_progress.jsonl" `
            --starting-offsets latest --max-offsets $mo --latency-every 1 --idle-stop-s 90 --max-runtime-s 3600 *> $log
    } -ArgumentList $P, $Experiment, (Join-Path $logs "pipeline_${Experiment}_$part.log"), $name, $maxOffsets
}

"[$(Get-Date -Format o)] reset $Prev -> $Experiment"
& $py -m clickstream.reset_experiment $Prev --new $Experiment --fs hdfs 2>&1 | Select-String 'registered|Deleted|refusing|reset done'
$p1 = Start-Pipeline 'part1'
$prog = Join-Path $P "runs\$Experiment\spark_progress.jsonl"
$deadline = (Get-Date).AddMinutes(7)
do { Start-Sleep -Seconds 5; $n = 0
     if (Test-Path $prog) { $n = @(Get-Content $prog | ForEach-Object { ($_ | ConvertFrom-Json).query } | Sort-Object -Unique).Count }
} until ($n -ge 5 -or (Get-Date) -gt $deadline)
"[$(Get-Date -Format o)] pipeline part 1 ready: $n queries (maxOffsetsPerTrigger $maxOffsets)"
if ($n -lt 5) { "not ready, aborting"; exit 1 }

$replayOut = Join-Path $logs "replay_$Experiment.txt"
$rj = Start-Job -ScriptBlock {
    param($P, $py, $count, $rate, $seed, $exp, $out)
    Set-Location $P; $env:PYTHONIOENCODING = 'utf-8'
    & $py -m clickstream.kafka.replay --count $count --rate $rate --seed $seed --invalid-pct 1 --dup-pct 2 `
        --late-within-pct 1 --late-beyond-pct 0.5 --experiment $exp *> $out
} -ArgumentList $P, $py, ($Rate * $Seconds), $Rate, $Seed, $Experiment, $replayOut
"[$(Get-Date -Format o)] replay started ($Rate ev/s, $($Rate * $Seconds) events, anomalies on)"

Start-Sleep -Seconds $KillAfterS
$killAt = Get-Date -Format o
docker kill $name | Out-Null
"[$killAt] KILL driver container $name"
Wait-Job $p1 -Timeout 60 | Out-Null
Start-Sleep -Seconds $OutageS
"[$(Get-Date -Format o)] RESTART on the same checkpoints"
$p2 = Start-Pipeline 'part2'

Wait-Job $rj -Timeout 1800 | Out-Null
"[$(Get-Date -Format o)] replay done: " + ((Select-String -Path $replayOut -Pattern '"run_id"' | Select-Object -Last 1).Line)
Wait-Job $p2 -Timeout 1800 | Out-Null
"[$(Get-Date -Format o)] pipeline part 2 stopped: " + ((Select-String -Path (Join-Path $logs "pipeline_${Experiment}_part2.log") -Pattern 'PIPE\|stop' | Select-Object -Last 1).Line)
"KILL_AT=$killAt"
