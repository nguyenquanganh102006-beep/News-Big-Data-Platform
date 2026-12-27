# Run in repository root. Never start a second engine in parallel.
param([int]$HistoryProcess=0, [int]$DiagnosticProcess=0)
$ErrorActionPreference = 'Stop'
$env:V2_IMAGE = 'a2v2live'
$env:V2_CPU = '8'
$env:GIT_COMMIT = git rev-parse HEAD
$env:PYTHONUTF8 = '1'
$env:PYTHONPATH = 'src;tests'
$python = (Resolve-Path .venv/Scripts/python.exe).Path
$folder = (Resolve-Path phase3/v2/a2).Path

function Invoke-A2Measurement([string]$Mode) {
    docker compose -f phase3/compose.yaml -f phase3/v2/compose.yaml run --rm -T -w /work/a2exec processor python -u -m phase3.v2.a2.run $Mode
    if ($LASTEXITCODE) { throw "Measurement stopped in $Mode" }
}

function Write-A2Report {
    & $python -m phase3.v2.a2.report --edges 19
    if ($LASTEXITCODE) { throw 'Report failed' }
}

foreach ($task in @($HistoryProcess,$DiagnosticProcess)) {
    if ($task -and (Get-Process -Id $task -ErrorAction SilentlyContinue)) {
        Write-Output "Waiting for preparation PID $task"
        Wait-Process -Id $task
    }
}
if (docker ps --filter 'name=a2p3-processor-run-' --format '{{.Names}}') { throw 'Another engine is active' }
docker compose -f phase3/compose.yaml -f phase3/v2/compose.yaml run --rm -T processor python -m phase3.v2.a2.preflight
if ($LASTEXITCODE) { throw 'Preflight failed' }
Invoke-A2Measurement pilot
Write-A2Report
if (!(Test-Path "$folder/frozen.json")) { throw 'Incomplete pilot' }
Invoke-A2Measurement edges
Invoke-A2Measurement recovery
Write-A2Report
if (!(Test-Path "$folder/gate.json")) { throw 'Incomplete correctness checks' }
$stop = Join-Path (Resolve-Path phase3) 'signals/stop'
if (Test-Path -LiteralPath $stop) { Remove-Item -LiteralPath $stop }
$watcher = Start-Process -WindowStyle Hidden -FilePath powershell -PassThru -ArgumentList '-NoProfile -ExecutionPolicy Bypass -File phase3/faults.ps1' -RedirectStandardError data_artifacts/a2fault.err
try {
    Start-Sleep -Seconds 1
    if ($watcher.HasExited) { throw 'Fault observer unavailable' }
    Invoke-A2Measurement official
} finally {
    New-Item -ItemType File -Path $stop -Force | Out-Null
    Write-A2Report
}
