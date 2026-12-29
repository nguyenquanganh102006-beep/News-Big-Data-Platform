param(
    [switch] $Start,
    [string] $Restore = ""
)
$ErrorActionPreference = "Stop"
$repo = (Resolve-Path (Join-Path $PSScriptRoot "../..")).Path
Push-Location $repo
try {
    $compose = @("compose", "--env-file", "configs/live.env", "-f", "docker-compose.yml",
        "-f", "infrastructure/docker/compose.live-continuous.yaml",
        "--profile", "stream", "--profile", "schedule", "--profile", "collector")
    $resolved = & docker @compose config --format json
    if ($LASTEXITCODE -ne 0) { throw "Invalid live configuration" }
    $config = $resolved | Out-String | ConvertFrom-Json
    foreach ($service in @("collector", "relay", "stream", "schedule", "jobmanager")) {
        if ($config.services.$service.environment.PHASE7_HDFS_ROOT -ne "/a2_live") {
            throw "Unexpected HDFS root on $service"
        }
    }
    if ($config.name -ne "a2phase7" -or
        $config.services.stream.environment.PHASE7_MONGO_DB -ne "phase7_live" -or
        $config.services.schedule.environment.PHASE7_MONGO_DB -ne "phase7_live") {
        throw "Unexpected live project or Gold database"
    }
    $jar = "infrastructure/flink/target/phase7-stream-1.0.0.jar"
    if (!(Test-Path -LiteralPath $jar -PathType Leaf)) { throw "Build the Flink JAR first" }
    $images = & docker @compose config --images stream jobmanager
    if ($LASTEXITCODE -ne 0) { throw "Cannot determine image names" }
    foreach ($image in $images) {
        & docker image inspect $image --format "{{.Id}}" | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Missing image $image" }
    }
    if (!$Start) {
        Write-Host "Live streaming and batch configuration, images and JAR are ready."
        return
    }
    $running = & docker ps --format "{{.Names}}"
    if ($LASTEXITCODE -ne 0) { throw "Cannot check for active backfill" }
    if ($running -match '^a2-(history|supplement)') {
        throw "Pause the offline history or supplement worker before starting live processing."
    }
    if ($Restore -and $Restore -notmatch '^hdfs://namenode:8020/a2_live/flink/checkpoints/[a-zA-Z0-9_/-]+$') {
        throw "Restore must point to a checkpoint under /a2_live/flink/checkpoints"
    }
    & docker @compose up -d --no-build --wait stream jobmanager taskmanager
    if ($LASTEXITCODE -ne 0) { throw "Streaming dependencies did not start" }
    $jobs = (Invoke-RestMethod -Uri "http://127.0.0.1:18081/jobs/overview" -TimeoutSec 15).jobs
    if (!($jobs | Where-Object { $_.name.StartsWith("Phase 7") -and $_.state -notin "FAILED","FINISHED","CANCELED" })) {
        & infrastructure/flink/submit-stream.ps1 -Jar $jar -Restore $Restore
    }
    & docker @compose up -d --no-build --wait relay collector schedule
    if ($LASTEXITCODE -ne 0) { throw "Relay, collector or batch scheduler did not start" }
} finally {
    Pop-Location
}
