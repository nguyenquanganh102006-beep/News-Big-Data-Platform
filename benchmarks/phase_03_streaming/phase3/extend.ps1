# Run from the repository root. The original suite has its own supervisor.
param(
    [ValidateSet('prepare','measure','diagnostic','audit','smoke')][string]$Stage='prepare',
    [switch]$Retry
)
$ErrorActionPreference = 'Stop'
$env:GIT_COMMIT = git rev-parse HEAD
$env:P3_IMAGE = 'a2p3all'
$env:PYTHONUTF8 = '1'

function Invoke-ExtensionStep {
    param([string[]]$Arguments)
    $active = docker ps --filter 'label=com.docker.compose.project=a2p3' --filter 'label=com.docker.compose.service=processor' --quiet
    if ($LASTEXITCODE -ne 0 -or $active) { throw "Processor already active or Docker unavailable" }
    Write-Output "Phase3 $Arguments"
    docker compose -f phase3/compose.yaml run --rm -T processor python -u -m @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Phase 3 step failed $Arguments" }
}

$mutex = [System.Threading.Mutex]::new($false,'Local\A2Phase3Extension')
$owner = $false
try {
    $owner = $mutex.WaitOne(0)
    if (-not $owner) { throw 'Extension already active' }
    $retryArgs = @()
    if ($Retry) { $retryArgs += '--retry' }
    if ($Stage -in 'audit','prepare') {
        Invoke-ExtensionStep -Arguments @('phase3.extension_data')
    }
    if ($Stage -eq 'prepare') {
        Invoke-ExtensionStep -Arguments @('phase3.extension_state')
    }
    if ($Stage -in 'prepare','smoke') {
        Invoke-ExtensionStep -Arguments @('unittest','discover','-s','phase3/tests')
        Invoke-ExtensionStep -Arguments (@('phase3.extension','smoke') + $retryArgs)
        Invoke-ExtensionStep -Arguments @('phase3.extension','lock')
    }
    if ($Stage -eq 'measure') {
        Invoke-ExtensionStep -Arguments (@('phase3.extension','official') + $retryArgs)
        .venv/Scripts/python.exe -m phase3.extension_analysis
        if ($LASTEXITCODE -ne 0) { throw 'Extension analysis failed' }
    }
    if ($Stage -eq 'diagnostic') {
        Invoke-ExtensionStep -Arguments (@('phase3.extension','diagnostic') + $retryArgs)
    }
} finally {
    if ($owner) { $mutex.ReleaseMutex() }
    $mutex.Dispose()
}
