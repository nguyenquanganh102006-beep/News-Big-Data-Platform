# Read-only preflight by default. With -Execute, stop and resubmit the idle
# integration job from its retained checkpoint. Do not run during ingestion.
[CmdletBinding()]
param(
    [switch] $Execute,
    [string] $PreviousJar,
    [ValidateRange(15, 600)] [int] $TimeoutSeconds = 180
)
$ErrorActionPreference = "Stop"
$compose = Join-Path $PSScriptRoot "../../docker-compose.yml"
$jar = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "target/phase7-stream-1.0.0.jar")).Path
$base = "http://127.0.0.1:18081/jobs"
$jobName = "Phase 7 $([char]0xb7) RabbitMQ to A2 Silver and Gold"

function Get-IntegrationJobs {
    (Invoke-RestMethod "$base/overview" -TimeoutSec 10).jobs |
        Where-Object { $_.state -notin "FAILED", "FINISHED", "CANCELED" }
}

function Get-RetainedCheckpoint([string] $JobId) {
    $checkpoint = (Invoke-RestMethod "$base/$JobId/checkpoints" -TimeoutSec 10).latest.completed
    $expected = "hdfs://namenode:8020$hdfsRoot/flink/checkpoints/$JobId/chk-$($checkpoint.id)"
    if ($checkpoint.status -ne "COMPLETED" -or $checkpoint.discarded -or $checkpoint.external_path -cne $expected) {
        throw "No retained $hdfsRoot checkpoint for job $JobId"
    }
    $checkpoint
}

if ($env:COMPOSE_PROJECT_NAME -and $env:COMPOSE_PROJECT_NAME -ne "a2phase7") {
    throw "Use only the isolated a2phase7 Compose project"
}
$endpoint = docker compose -f $compose port jobmanager 8081
if ($LASTEXITCODE -ne 0 -or "$endpoint" -ne "127.0.0.1:18081") { throw "Unexpected Flink endpoint" }
# Read the running namespace, even when the stack was started with --env-file.
$hdfsRoot = docker compose -f $compose exec -T jobmanager printenv PHASE7_HDFS_ROOT
if ($LASTEXITCODE -ne 0 -or "$hdfsRoot" -notmatch '^(/[a-zA-Z0-9_-]+)+$') {
    throw "Missing or invalid HDFS root on JobManager"
}
$remote = docker compose -f $compose exec -T jobmanager sha256sum /tmp/phase7-stream.jar
$sha = (Get-FileHash $jar -Algorithm SHA256).Hash
$previousSha = if ($PreviousJar) { (Get-FileHash -LiteralPath $PreviousJar -Algorithm SHA256).Hash } else { $sha }
if ($LASTEXITCODE -ne 0 -or ($remote -split '\s+')[0] -ne $previousSha) { throw "JobManager JAR mismatch" }
$jobs = @(Get-IntegrationJobs)
if ($jobs.Count -ne 1 -or $jobs[0].state -ne "RUNNING" -or $jobs[0].name -cne $jobName) {
    throw "Expected only the running Phase 7 RabbitMQ job"
}
$old = $jobs[0].jid
$policy = (Invoke-RestMethod "$base/$old/checkpoints/config" -TimeoutSec 10).externalization
if ($policy.enabled -ne $true -or $policy.delete_on_cancellation -ne $false) {
    throw "Job must retain externalized checkpoints on cancellation"
}
$queues = docker compose -f $compose exec -T rabbitmq rabbitmqctl -q list_queues name messages
if ($LASTEXITCODE -ne 0 -or !($queues -match '^a2\.phase7\.articles\s+0\s*$')) {
    throw "RabbitMQ articles queue must be empty"
}
$prior = Get-RetainedCheckpoint $old
if (!$Execute) {
    Write-Output "Ready for -Execute. No changes made. Latest checkpoint $($prior.external_path)"
    return
}

$started = [DateTime]::UtcNow
$timer = [Diagnostics.Stopwatch]::StartNew()
Invoke-RestMethod "$base/${old}?mode=cancel" -Method Patch -TimeoutSec 15 | Out-Null
do {
    $state = (Invoke-RestMethod "$base/$old" -TimeoutSec 10).state
    if ($state -eq "CANCELED") { break }
    if ($timer.Elapsed.TotalSeconds -gt $TimeoutSeconds) { throw "Cancellation timeout, state $state" }
    Start-Sleep -Milliseconds 500
} while ($true)

# Another checkpoint may complete between preflight and cancellation.
$retained = Get-RetainedCheckpoint $old
$restore = $retained.external_path
Write-Host "Job canceled. To resume manually if needed, run submit-stream.ps1 -Restore $restore"
& (Join-Path $PSScriptRoot "submit-stream.ps1") -Jar $jar -Restore $restore | Out-Host
$deadline = $timer.Elapsed.TotalSeconds + $TimeoutSeconds
$runningSeconds = $null
do {
    $active = @(Get-IntegrationJobs)
    if ($active.Count -gt 1) { throw "Multiple active jobs after restore" }
    if ($active.Count -eq 1 -and $active[0].name -ceq $jobName -and $active[0].state -eq "RUNNING") {
        $new = $active[0].jid
        if ($new -eq $old) { throw "Original job still running" }
        if ($null -eq $runningSeconds) { $runningSeconds = $timer.Elapsed.TotalSeconds }
        $latest = (Invoke-RestMethod "$base/$new/checkpoints" -TimeoutSec 10).latest
        if ($latest.completed.status -eq "COMPLETED") {
            if ($latest.restored.id -ne $retained.id -or $latest.restored.external_path.TrimEnd('/') -cne $restore) {
                throw "Flink did not report recovery from $restore"
            }
            $after = Get-RetainedCheckpoint $new
            [ordered]@{
                started_utc = $started.ToString("o")
                jar_sha256 = $sha
                previous_jar_sha256 = $previousSha
                canceled_job = $old
                restored_job = $new
                restored_checkpoint = $restore
                state_bytes = $retained.state_size
                next_checkpoint = $after.external_path
                seconds_to_running = $runningSeconds
                seconds_to_verified_checkpoint = $timer.Elapsed.TotalSeconds
            } | ConvertTo-Json
            return
        }
    }
    Start-Sleep -Seconds 1
} while ($timer.Elapsed.TotalSeconds -lt $deadline)
throw "No verified successor checkpoint after resubmission from $restore"
