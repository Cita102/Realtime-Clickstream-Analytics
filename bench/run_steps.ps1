<#
.SYNOPSIS
  E4 step load: run one replay per rate (no anomalies), ~StepSeconds each, with a drain pause between steps.
  The pipeline must already be running. Appends "rate<TAB>run_id" lines to runs\<Label>\steps.tsv.
.EXAMPLE
  powershell -File .\bench\run_steps.ps1 -Label steps_1 -Rates 50,100,200,400,800
#>
param([string]$Label, [string]$Rates, [int]$StepSeconds = 180, [int]$PauseSeconds = 45, [int]$SeedBase = 100)
$ErrorActionPreference = 'Continue'
# -File passes "50,100,200" as ONE string, so take a comma-separated string and split it here
$rateList = @($Rates -split ',' | ForEach-Object { [int]$_.Trim() })   # new variable: $Rates is typed [string]
$env:PYTHONIOENCODING = 'utf-8'
$Project = Split-Path -Parent $PSScriptRoot
Set-Location $Project   # `python -m clickstream...` runs from the repository root
$log = Join-Path $Project "runs\$Label\steps.tsv"
New-Item -ItemType Directory -Force (Join-Path $Project 'runs\logs') | Out-Null
$i = 0
foreach ($r in $rateList) {
    $i++
    $out = Join-Path $Project "runs\logs\step_${Label}_${r}_$i.txt"
    & (Join-Path $Project '.venv\Scripts\python.exe') -m clickstream.kafka.replay `
        --count ($r * $StepSeconds) --rate $r --seed ($SeedBase + $i) *> $out
    $run = (Select-String -Path $out -Pattern '"run_id": "([^"]+)"' | Select-Object -Last 1).Matches.Groups[1].Value
    Add-Content -Path $log -Value "$r`t$run"
    "step $i rate $r run $run exit $LASTEXITCODE"
    Start-Sleep -Seconds $PauseSeconds
}
