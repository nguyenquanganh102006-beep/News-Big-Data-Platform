# Run in a dedicated PowerShell process. Only target the disposable Compose services.
$ErrorActionPreference = 'Stop'
$signals = Join-Path $PSScriptRoot 'signals'
[System.IO.Directory]::CreateDirectory($signals) | Out-Null
$stop = Join-Path $signals 'stop'

function Write-Phase3Signal([string]$Path, [string]$Value) {
    $tmp = "$Path.$PID.partial"
    [System.IO.File]::WriteAllText($tmp, $Value, [System.Text.UTF8Encoding]::new($false))
    [System.IO.File]::Move($tmp, $Path)
}

function Get-Phase3Epoch {
    return ([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds() / 1000.0).ToString(
        'F3', [System.Globalization.CultureInfo]::InvariantCulture)
}

function Get-Phase3Container([string]$Name) {
    $raw = docker container inspect $Name
    if ($LASTEXITCODE -ne 0) { throw "Could not inspect $Name" }
    return @(($raw -join [Environment]::NewLine) | ConvertFrom-Json)[0]
}

function Invoke-Phase3Outage([string]$Fault, [string]$Prefix) {
    if ($Fault -eq '.F5') {
        $name = 'a2p3-kafka-1'
        $project = 'a2p3'
        $service = 'kafka'
    } elseif ($Fault -eq '.F6') {
        $name = 'a2phase1-nn-1'
        $project = 'a2phase1'
        $service = 'nn'
    } else { throw "Unknown failure $Fault" }
    $container = Get-Phase3Container $name
    if ($container.Name -ne "/$name" -or
        $container.Config.Labels.'com.docker.compose.project' -ne $project -or
        $container.Config.Labels.'com.docker.compose.service' -ne $service -or
        $container.State.Status -ne 'running' -or $container.State.Paused) {
        throw "Unexpected or already paused service $name"
    }
    # Use the verified ID throughout so a replacement container cannot be targeted.
    $id = $container.Id
    $ownsPause = $false
    try {
        docker container pause $id | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Could not pause $name" }
        $ownsPause = $true
        Write-Phase3Signal "$Prefix.paused" (Get-Phase3Epoch)
        Start-Sleep -Milliseconds 3000
    } finally {
        if ($ownsPause) {
            $restored = $false
            for ($attempt = 0; $attempt -lt 3; $attempt++) {
                docker container unpause $id | Out-Null
                if ($LASTEXITCODE -eq 0) {
                    $restored = $true
                    break
                }
                Start-Sleep -Milliseconds 250
            }
            if (-not $restored) { throw "Failed to unpause $name ($id)" }
            Write-Phase3Signal "$Prefix.restored" (Get-Phase3Epoch)
        }
    }
}

$mutex = [System.Threading.Mutex]::new($false, 'Local\A2Phase3FaultObserver')
$active = $false
try {
    $active = $mutex.WaitOne(0)
    if (-not $active) { throw 'A Phase 3 fault observer is already running' }
    while (-not (Test-Path -LiteralPath $stop)) {
        foreach ($request in Get-ChildItem -LiteralPath $signals -File) {
            if ($request.Extension -notin '.F5','.F6') { continue }
            if (Test-Path -LiteralPath $stop) { break }
            $prefix = Join-Path $signals $request.BaseName
            if ((Test-Path -LiteralPath "$prefix.restored") -or
                (Test-Path -LiteralPath "$prefix.paused") -or
                (Test-Path -LiteralPath "$prefix.error")) { continue }
            try {
                Invoke-Phase3Outage $request.Extension $prefix
            } catch {
                Write-Phase3Signal "$prefix.error" $_.Exception.Message
                throw
            }
        }
        Start-Sleep -Milliseconds 50
    }
} finally {
    if ($active) { $mutex.ReleaseMutex() }
    $mutex.Dispose()
}
