# Run from the repository root after the pilot. Single-machine, serial benchmark.
param([string]$Session = 'official')
$ErrorActionPreference = 'Stop'
if ($Session -notmatch '^[A-Za-z0-9_-]+$') { throw "Invalid session" }
if (-not (Test-Path -LiteralPath phase3/locked.json)) { throw "Missing pilot lock" }
$env:GIT_COMMIT = git rev-parse HEAD
$env:P3_IMAGE = 'a2p3all'
$env:PYTHONUTF8 = '1'
$signals = Join-Path $PSScriptRoot 'signals'
[IO.Directory]::CreateDirectory($signals) | Out-Null
$stop = Join-Path $signals 'stop'
if (Test-Path -LiteralPath $stop) { Remove-Item -LiteralPath $stop }
$observer = Start-Process -WindowStyle Hidden -PassThru -FilePath powershell.exe -ArgumentList '-NoProfile','-ExecutionPolicy','Bypass','-File','phase3/faults.ps1' -RedirectStandardError "data_artifacts/$Session-observer.err"
try {
    Start-Sleep -Seconds 1
    if ($observer.HasExited) { throw "Fault observer exited" }
    foreach ($family in 'B0','all') {
        $repeats = if ($family -eq 'B0') { 3 } else { 2 }
        docker compose -f phase3/compose.yaml run --rm -T processor python -u -m phase3.runner --mode full --session $Session --engine all --benchmark $family --repeats $repeats --seed 31 --resume
        if ($LASTEXITCODE -ne 0) { throw "Inspect failed run in $Session before resuming" }
    }
} finally {
    New-Item -ItemType File -Force $stop | Out-Null
    $observer.WaitForExit()
    if (Test-Path -LiteralPath "phase3/results/$Session") {
        .venv/Scripts/python.exe -m phase3.analysis $Session --out "phase3/reports/$Session"
        if ($LASTEXITCODE -ne 0) { throw "Analysis failed" }
    }
}
