$ErrorActionPreference = "Stop"
$compose = Join-Path $PSScriptRoot "../../docker-compose.yml"

function Invoke-Phase7Compose {
    & docker compose --project-name news-smoke --file $compose @args
    if ($LASTEXITCODE -ne 0) { throw "Phase 7 Compose command failed ($LASTEXITCODE)" }
}

Invoke-Phase7Compose up -d --wait --wait-timeout 240 namenode datanode1 datanode2 datanode3 rabbitmq mongo jobmanager taskmanager
Invoke-Phase7Compose run --rm --no-deps -T mongo-init
$probe = "/_phase7_smoke/" + [Guid]::NewGuid().ToString("N")
$hdfsCheck = @'
set -euo pipefail
probe="$1"
for i in $(seq 1 60); do
  report=$(hdfs dfsadmin -report -live 2>/dev/null || true)
  if [[ "$report" == *"Live datanodes (3)"* ]]; then break; fi
  sleep 2
done
if [[ "$report" != *"Live datanodes (3)"* ]]; then
  echo "Expected three live data nodes" >&2
  exit 1
fi
timeout 120 hdfs dfsadmin -safemode wait
hdfs dfs -mkdir -p "$probe"
trap 'hdfs dfs -rm -r "$probe" >/dev/null' EXIT
printf 'phase7-rf2' | hdfs dfs -put - "$probe/rf2.txt"
test "$(hdfs dfs -stat %r "$probe/rf2.txt")" = 2
test "$(hdfs dfs -cat "$probe/rf2.txt")" = phase7-rf2
hdfs fsck "$probe/rf2.txt" -files -blocks -locations
'@
$encodedHdfs = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes(($hdfsCheck -replace "`r`n", "`n")))
Invoke-Phase7Compose exec -T namenode bash -ec "echo $encodedHdfs | base64 -d | bash -s -- $probe"

$mongoCheck = @'
const session = db.getMongo().startSession();
const probe = session.getDatabase("phase7_smoke").transactions;
const id = new ObjectId();
try {
  session.startTransaction();
  probe.insertOne({_id: id, verification: "phase7"});
  session.commitTransaction();
  if (!probe.findOne({_id: id})) throw new Error("Commit missing");
} finally {
  probe.deleteOne({_id: id});
  session.endSession();
}
'@
$encodedMongo = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($mongoCheck))
Invoke-Phase7Compose exec -T mongo bash -ec "echo $encodedMongo | base64 -d | mongosh --quiet --file /dev/stdin"
Invoke-Phase7Compose exec -T rabbitmq rabbitmq-diagnostics -q check_port_listener 5672
$flink = $null
for ($attempt = 0; $attempt -lt 30; $attempt++) {
    $flink = Invoke-RestMethod -Uri http://127.0.0.1:18081/overview
    if ($flink.taskmanagers -eq 1 -and $flink.'slots-total' -ge 1) { break }
    Start-Sleep -Seconds 2
}
if ($flink.taskmanagers -ne 1 -or $flink.'slots-total' -lt 1) {
    throw "Flink TaskManager or slot not available"
}
Invoke-Phase7Compose exec -T jobmanager flink run /opt/flink/examples/streaming/WordCount.jar
Write-Output "Phase 7 infrastructure smoke passed"
