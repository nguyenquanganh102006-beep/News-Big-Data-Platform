# Phase 7 integration infrastructure

Run from the repository root with Docker Desktop. The stack uses the isolated Compose project `a2phase7` and independent named volumes. Analytics (18084) and Serving (18092) read MongoDB replica-set snapshots. Only Bronze inventory reads HDFS directly. No analytical database file, sync worker or extra data volume is required. Leave any old volumes in place.

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File infra/phase7/smoke.ps1
```

The smoke command starts infrastructure, initializes the MongoDB replica set, verifies one HDFS block has two replicas, checks AMQP readiness, writes a MongoDB transaction, and submits a bounded Flink WordCount job. It removes test data and leaves service volumes available to subsequent integration tasks. Stop the project with `docker compose -f infra/phase7/compose.yaml stop`.

Build the Python application image and start the integration services after infrastructure is healthy. The Flink job is built from `phase7/flink/pom.xml`.

```powershell
docker compose -f infra/phase7/compose.yaml --profile stream build stream
docker compose -f infra/phase7/compose.yaml --profile stream --profile analytics --profile serving --profile schedule up -d --no-build
powershell.exe -NoProfile -ExecutionPolicy Bypass -File infra/phase7/submit-stream.ps1
```

The launcher accepts a retained HDFS checkpoint URI via `-Restore`. Run one batch with `docker compose -f infra/phase7/compose.yaml run --rm batch --cutoff 2026-12-28T10:00:00+00:00` against the configured development database. The cached `a2v2live:latest` base can accelerate stream and batch builds via `--build-arg PHASE7_APPS_BASE=a2v2live:latest`.

Build the dashboard **after** the application image with `docker compose -f infra/phase7/compose.yaml --profile analytics --profile dashboard build dashboard`, then run `docker compose -f infra/phase7/compose.yaml --profile analytics --profile dashboard up -d --no-build dashboard`. Open http://127.0.0.1:18501. Check http://127.0.0.1:18084/health for the MongoDB revision. HTTP 503 means the Gold snapshot is unavailable. There is no fallback.

Enable the optional RSS collector with `docker compose -f infra/phase7/compose.yaml --profile collector up -d --no-build collector` for 5-minute polling. The scheduler runs every 24 hours when work exists. Batch v4 filters first, deduplicates only accidents (24 hours), then extracts and matches (72 hours). Streaming retains its 4-hour window. See [runtime and isolated checks](../../docs/phase7/runtime_simplification.md).

| Service | Compose network | Host endpoint |
|---|---|---|
| HDFS NameNode | `hdfs://namenode:8020`, `http://namenode:9870` | `http://127.0.0.1:19877` UI and metadata |
| HDFS DataNodes | `datanode1`, `datanode2`, `datanode3` | WebHDFS data operations use the Compose network |
| RabbitMQ | `rabbitmq:5672` | `127.0.0.1:5677` |
| MongoDB replica set | `mongodb://mongo:27017/?replicaSet=a2` | `mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2` |
| Flink REST | `jobmanager:8081` | `http://127.0.0.1:18081` |
| Stream processing HTTP | `stream:8091` | Internal, enabled via `--profile stream` |

This topology is for local integration. MongoDB uses an unauthenticated loopback port, HDFS uses simple authentication and RabbitMQ defaults to the local fixture account `a2dev`. Keep the endpoints on this isolated network. Set RabbitMQ credentials using `PHASE7_RABBIT_USER` and `PHASE7_RABBIT_PASSWORD` before initializing a durable broker volume. Values used in the AMQP URI must be URL-safe. Production authentication and non-loopback deployment require separate configuration.

The smoke topology runs one 1 GiB TaskManager slot, a 768 MiB JobManager, four 640 MiB HDFS containers, a 768 MiB RabbitMQ broker and 1 GiB MongoDB. The two HDFS replicas use independent Docker volumes on the same host. Recovery from host failure requires an external backup.

## Historical verification before the switch to RF2

On 28 December 2026 the infrastructure smoke exited 0. HDFS reported three live DataNodes and one healthy probe block with `Live_repl=3`, without missing blocks or replicas. MongoDB committed and read back a probe transaction. RabbitMQ reported the AMQP listener and Flink WordCount finished in 3.195 seconds. The Hadoop-enabled Flink image then completed checkpoint 8 for job `0743707236a6f0a46ef780e043bb7a33` at `hdfs://namenode:8020/a2/flink/checkpoints/0743707236a6f0a46ef780e043bb7a33/chk-8`. Resource-profile capacity under concurrent load belongs to the system benchmark.
