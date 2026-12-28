param(
    [string] $Jar = (Join-Path $PSScriptRoot "../../phase7/flink/target/phase7-stream-1.0.0.jar"),
    [string] $Restore = ""
)
$ErrorActionPreference = "Stop"
$compose = Join-Path $PSScriptRoot "compose.yaml"
$jobName = "Phase 7"
$jobs = (Invoke-RestMethod -Uri http://127.0.0.1:18081/jobs/overview).jobs
if ($jobs | Where-Object { $_.name.StartsWith($jobName) -and $_.state -notin "FAILED","FINISHED","CANCELED" }) {
    throw "The Phase 7 stream job already exists"
}
$restoreFlag = ""
if ($Restore) {
    if ($Restore -notmatch '^hdfs://namenode:8020/[a-zA-Z0-9_./-]+$') {
        throw "Restore URI must reference a saved Phase 7 checkpoint on the Compose NameNode"
    }
    $restoreFlag = "-s $Restore"
}
$source = (Resolve-Path -LiteralPath $Jar).Path
& docker compose --file $compose cp $source jobmanager:/tmp/phase7-stream.jar
if ($LASTEXITCODE -ne 0) { throw "Could not copy the Phase 7 stream job" }
$command = 'export HADOOP_CLASSPATH="$(/opt/hadoop/bin/hadoop classpath --glob)"' + "`n" +
    "exec flink run -d $restoreFlag /tmp/phase7-stream.jar"
$encoded = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($command))
& docker compose --file $compose exec -T jobmanager bash -ec "echo $encoded | base64 -d | bash"
if ($LASTEXITCODE -ne 0) { throw "Flink rejected the Phase 7 stream job" }
