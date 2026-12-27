# Host-side, read-only sampling of the pinned shared infrastructure.
# Stop with Ctrl+C, or create data_artifacts/v2infra.stop. Remove that
# marker before restarting. New samples append to the existing CSV.
param(
    [ValidateRange(1, 3600)][int]$IntervalSeconds = 15
)

$ErrorActionPreference = 'Stop'
$root = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '../..')).Path
$folder = Join-Path $root 'data_artifacts'
[System.IO.Directory]::CreateDirectory($folder) | Out-Null
$output = Join-Path $folder 'v2infra.csv'
$stop = Join-Path $folder 'v2infra.stop'
$nodes = @('a2p3-kafka-1', 'a2phase1-nn-1', 'a2phase1-dn-1', 'a2phase1-dn-2', 'a2phase1-dn-3')
$culture = [System.Globalization.CultureInfo]::InvariantCulture

function Convert-Phase3DockerBytes([string]$Value) {
    if ($Value -notmatch '^\s*([0-9.]+)\s*([kmgtp]?)(i?)B\s*$') { return $null }
    $count = [double]::Parse($Matches[1], $culture)
    $power = ' kmgtp'.IndexOf($Matches[2].ToLowerInvariant())
    $factor = if ($Matches[3]) { 1024 } else { 1000 }
    return [long][math]::Round($count * [math]::Pow($factor, $power))
}

$watch = [System.Diagnostics.Stopwatch]::StartNew()
$next = 0
while (-not (Test-Path -LiteralPath $stop)) {
    $snapshot = @{}
    $started = [DateTimeOffset]::UtcNow
    # Docker rounds byte values before rendering. Network and block I/O
    # counters are cumulative for a container, never add them across samples.
    $samples = docker stats --no-stream --no-trunc --format '{{json .}}' @nodes
    $exitCode = $LASTEXITCODE
    $stamp = [DateTimeOffset]::UtcNow
    foreach ($line in $samples) {
        if ($line -notmatch '^\s*\{') { continue }
        $point = $line | ConvertFrom-Json
        $snapshot[$point.Name] = $point
    }
    $rows = foreach ($name in $nodes) {
        $point = $snapshot[$name]
        $mem = $point.MemUsage -split '/'
        $net = $point.NetIO -split '/'
        $io = $point.BlockIO -split '/'
        $cpu = if ($point.CPUPerc -match '^([0-9.]+)%$') {
            [double]::Parse($Matches[1], $culture).ToString($culture)
        }
        [PSCustomObject][ordered]@{
            timestamp_utc = $stamp.ToString('o')
            epoch_ms = $stamp.ToUnixTimeMilliseconds()
            sample_duration_ms = [long]($stamp-$started).TotalMilliseconds
            service = if ($name -like '*kafka*') { 'kafka' } else { 'hdfs' }
            container = $name
            container_id = $point.ID
            status = if ($null -eq $point) { 'missing' } elseif ($null -eq $cpu) { 'unavailable' } else { 'ok' }
            docker_exit = $exitCode
            cpu_pct_one_core = $cpu
            memory_bytes = Convert-Phase3DockerBytes $mem[0]
            memory_limit_bytes = Convert-Phase3DockerBytes $mem[1]
            rx_bytes = Convert-Phase3DockerBytes $net[0]
            tx_bytes = Convert-Phase3DockerBytes $net[1]
            disk_read_bytes = Convert-Phase3DockerBytes $io[0]
            disk_write_bytes = Convert-Phase3DockerBytes $io[1]
            pids = $point.PIDs
        }
    }
    $rows | Export-Csv -LiteralPath $output -NoTypeInformation -Append -Encoding UTF8
    do { $next += $IntervalSeconds } while ($next -le $watch.Elapsed.TotalSeconds)
    while ($watch.Elapsed.TotalSeconds -lt $next -and -not (Test-Path -LiteralPath $stop)) {
        Start-Sleep -Milliseconds 250
    }
}
