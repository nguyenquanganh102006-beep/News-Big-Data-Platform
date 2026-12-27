"""Phase 2 local task engines. Only independent duplicate features move to workers."""
import base64
import json
import os
from pathlib import Path
import pickle
import re
import subprocess
import sys
import tempfile

from scripts.phase2_features import WORKER_ENV, WORKERS


def _spark_features(title, description, body):
    from pyspark import TaskContext
    from scripts.phase2_features import features

    result = features((title, description, body))
    return os.getpid(), TaskContext.get().partitionId(), pickle.dumps(result, protocol=5)


class Engine:
    """Create a fresh instance for each measured run, then close before reading stats."""

    def __init__(self, name):
        if name not in ("B2", "B3"):
            raise ValueError(name)
        self.name = name
        self.workers = set()
        self.stats = dict(workers=0, partitions=0, tasks=0, shuffle_read_bytes=0,
                          shuffle_write_bytes=0, jobs=[])
        self.temp = tempfile.TemporaryDirectory(prefix="phase2-")
        self.root = Path(self.temp.name)
        if name == "B2":
            from pyspark.sql import SparkSession

            events = self.root / "events"
            events.mkdir()
            os.environ["PYSPARK_PYTHON"] = sys.executable
            os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
            builder = SparkSession.builder.master(f"local[{WORKERS}]").appName("A2-Phase2")
            for key, value in WORKER_ENV.items():
                builder = builder.config("spark.executorEnv." + key, value)
            self.spark = (builder
                          .config("spark.ui.enabled", "false")
                          .config("spark.sql.adaptive.enabled", "false")
                          .config("spark.sql.shuffle.partitions", WORKERS)
                          .config("spark.eventLog.enabled", "true")
                          .config("spark.eventLog.dir", events.as_uri())
                          .config("spark.eventLog.compress", "false")
                          .config("spark.sql.warehouse.dir", (self.root / "warehouse").as_uri())
                          .getOrCreate())
            self.spark.sparkContext.setLogLevel("ERROR")
            self.stats.update(version=self.spark.version, master=self.spark.sparkContext.master,
                              application=self.spark.sparkContext.applicationId)
        else:
            self.hadoop = Path(os.environ.get("HADOOP_HOME", "/opt/hadoop"))
            self.jar = next((self.hadoop / "share/hadoop/tools/lib").glob("hadoop-streaming-*.jar"))
            self.stats.update(jar=self.jar.name, master="LocalJobRunner")

    def map(self, rows):
        rows = list(rows)
        if not rows:
            return []
        job = dict(rows=len(rows))
        self.stats["jobs"].append(job)
        result = [None] * len(rows)
        workers, parts = set(), set()
        records = self._spark(rows) if self.name == "B2" else self._hadoop(rows, job)
        for idx, pid, partition, payload in records:
            if not 0 <= idx < len(rows) or result[idx] is not None:
                raise RuntimeError(f"Unexpected feature index {idx}")
            # Only deserialize this invocation's own worker output.
            result[idx] = pickle.loads(payload)
            workers.add(pid)
            parts.add(partition)
        if any(row is None for row in result):
            raise RuntimeError("Incomplete feature output")
        self.workers.update(workers)
        job.update(workers=len(workers), partitions=len(parts))
        self.stats["workers"] = len(self.workers)
        self.stats["partitions"] += len(parts)
        return result

    def _spark(self, rows):
        from pyspark.sql.functions import udf

        df = self.spark.createDataFrame(
            [(idx, *row) for idx, row in enumerate(rows)],
            "idx long, title string, description string, body string",
        )
        compute = udf(_spark_features, "struct<pid:int,part:int,payload:binary>")
        # Collect only computed features. TF-IDF and prior-canonical decisions
        # require the full ordered window back in the shared A2 process.
        out = df.repartition(WORKERS).select("idx", compute("title", "description", "body").alias("f"))
        for idx, feature in out.collect():
            yield idx, *feature

    def _hadoop(self, rows, job):
        with tempfile.TemporaryDirectory(dir=self.root) as tmp:
            inputs, output = Path(tmp) / "in", Path(tmp) / "out"
            inputs.mkdir()
            # One split per file. Global numeric order is restored by the
            # Hadoop sort/shuffle with a single streaming identity reducer.
            for slot in range(min(len(rows), WORKERS)):
                with (inputs / str(slot)).open("w", encoding="utf-8") as f:
                    for idx in range(slot, len(rows), WORKERS):
                        f.write(json.dumps([idx, rows[idx]], ensure_ascii=False) + "\n")
            args = [str(self.hadoop / "bin/hadoop"), "jar", str(self.jar),
                    "-D", "mapreduce.framework.name=local", "-D", "fs.defaultFS=file:///",
                    "-D", f"mapreduce.local.map.tasks.maximum={WORKERS}", "-D", "mapreduce.job.reduces=1",
                    "-D", "mapreduce.task.io.sort.mb=32", "-D", f"hadoop.tmp.dir={tmp}/scratch",
                    "-input", str(inputs), "-output", str(output),
                    "-cmdenv", "PYTHONPATH=" + os.environ["PYTHONPATH"],
                    "-mapper", f"{sys.executable} -m scripts.phase2_mapper", "-reducer", "/bin/cat"]
            proc = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                  text=True, errors="replace",
                                  env=dict(os.environ, HADOOP_HEAPSIZE_MAX="1024m", **WORKER_ENV))
            log = proc.stdout
            if proc.returncode or not (output / "_SUCCESS").exists():
                print(log[-5000:], file=sys.stderr)
                raise RuntimeError(f"Hadoop Streaming failed (exit {proc.returncode})")
            job["job_id"] = re.search(r"Job (job_local\d+_\d+) completed successfully", log)[1]
            counters = dict(re.findall(r"^\s*([A-Za-z ]+?)\s*=(\d+)$", log, re.M))
            job.update(map_records=int(counters["Map input records"]),
                       reduce_records=int(counters["Reduce output records"]),
                       maps=int(counters["Shuffled Maps"]), reducers=len(list(output.glob("part-*"))),
                       shuffle_read_bytes=int(counters["Reduce shuffle bytes"]),
                       shuffle_write_bytes=int(counters["Map output materialized bytes"]))
            if job["map_records"] != len(rows) or job["reduce_records"] != len(rows):
                raise RuntimeError("Unexpected Hadoop record counts")
            self.stats["tasks"] += job["maps"] + job["reducers"]
            for key in ("shuffle_read_bytes", "shuffle_write_bytes"):
                self.stats[key] += job[key]
            with next(output.glob("part-*")).open("rb") as f:
                for expected, line in enumerate(f):
                    idx, pid, part, raw = line.rstrip().split(b"\t")
                    if int(idx) != expected:
                        raise RuntimeError("Unordered reducer output")
                    yield int(idx), int(pid), int(part), base64.b64decode(raw, validate=True)

    def close(self):
        try:
            if self.name == "B2":
                self.spark.stop()
                self._spark_counters()
        finally:
            self.temp.cleanup()

    def _spark_counters(self):
        stages = {}
        for file in (self.root / "events").glob("local-*"):
            with file.open(encoding="utf-8") as log:
                for line in log:
                    event = json.loads(line)
                    if event["Event"] != "SparkListenerTaskEnd":
                        continue
                    metrics = event["Task Metrics"]
                    read = metrics["Shuffle Read Metrics"]
                    stage = stages.setdefault(event["Stage ID"], dict(
                        tasks=0, shuffle_read_bytes=0, shuffle_write_bytes=0, executor_run_ms=0))
                    stage["tasks"] += 1
                    stage["shuffle_read_bytes"] += read["Remote Bytes Read"] + read["Local Bytes Read"]
                    stage["shuffle_write_bytes"] += metrics["Shuffle Write Metrics"]["Shuffle Bytes Written"]
                    stage["executor_run_ms"] += metrics["Executor Run Time"]
        self.stats["stages"] = stages
        for key in ("tasks", "shuffle_read_bytes", "shuffle_write_bytes"):
            self.stats[key] = sum(stage[key] for stage in stages.values())
        if self.stats["jobs"] and not self.stats["tasks"]:
            raise RuntimeError("Missing Spark executor task evidence")
