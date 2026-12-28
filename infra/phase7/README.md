# Phase 7 integration infrastructure

Run from the repository root with Docker Desktop. The stack uses the isolated Compose project `a2phase7` and independent named volumes.

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File infra/phase7/smoke.ps1
```

The smoke command starts infrastructure, initializes the MongoDB replica set, verifies one HDFS block has three replicas, checks AMQP readiness, writes a MongoDB transaction, and submits a bounded Flink WordCount job. It removes test data and leaves service volumes available to subsequent integration tasks. Stop the project with `docker compose -f infra/phase7/compose.yaml stop`.

| Service | Compose network | Host endpoint |
|---|---|---|
| HDFS NameNode | `hdfs://namenode:8020`, `http://namenode:9870` | `http://127.0.0.1:19877` UI and metadata |
| HDFS DataNodes | `datanode1`, `datanode2`, `datanode3` | WebHDFS data operations use the Compose network |
| RabbitMQ | `rabbitmq:5672` | `127.0.0.1:5677` |
| MongoDB replica set | `mongodb://mongo:27017/?replicaSet=a2` | `mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2` |
| Flink REST | `jobmanager:8081` | `http://127.0.0.1:18081` |
| Stream processing HTTP | `stream:8091` | Internal, enabled via `--profile stream` |

This topology is for local integration. MongoDB uses an unauthenticated loopback port, HDFS uses simple authentication and RabbitMQ defaults to the local fixture account `a2dev`. Keep the endpoints on this isolated network. Set RabbitMQ credentials using `PHASE7_RABBIT_USER` and `PHASE7_RABBIT_PASSWORD` before initializing a durable broker volume. Values used in the AMQP URI must be URL-safe. Production authentication and non-loopback deployment require separate configuration.

The smoke topology runs one 1 GiB TaskManager slot, a 768 MiB JobManager, four 640 MiB HDFS containers, a 768 MiB RabbitMQ broker and 1 GiB MongoDB. The three HDFS replicas use independent Docker volumes on the same host. Recovery from host failure requires an external backup.
