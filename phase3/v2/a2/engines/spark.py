"""Structured Streaming admission, then executor work only on journal changes."""
import os
from pathlib import Path
import sys


def _extract_partition(rows):
    from phase3.v2.a2.features import extract

    for row in rows:
        yield os.getpid(), extract(row)


def run(topic, group, checkpoint, config, submit, ready):
    from pyspark.sql import SparkSession

    os.environ["PYSPARK_PYTHON"] = sys.executable
    jars = ",".join(str(path) for path in sorted(Path("/opt/spark-kafka").glob("*.jar")))
    workers, partitions = int(config["workers"]), int(config["partitions"])
    limit = int(config["batch"])
    spark = (SparkSession.builder.master(f"local[{workers}]").appName(group)
             .config("spark.jars", jars)
             .config("spark.executorEnv.POLARS_MAX_THREADS", "1")
             .config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.scheduler.mode", "FAIR")
             .config("spark.sql.shuffle.partitions", partitions)
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    jobs = 0

    def process(rows):
        nonlocal jobs
        if not rows:
            return []
        # Only the independent, changed journal rows travel to executors.
        # parallelize and mapPartitions preserve the owner's input order.
        task_count = min(workers, len(rows))
        result = (spark.sparkContext.parallelize(rows, task_count)
                  .mapPartitions(_extract_partition).collect())
        if len(result) != len(rows):
            raise RuntimeError("incomplete Spark extraction batch")
        jobs += 1
        if jobs <= 5 or jobs % 100 == 0:
            print("Spark extraction", jobs, "workers", len({pid for pid,_ in result}),
                  "tasks", task_count, "changed", len(result))
        return [row for _,row in result]

    def apply(batch, batch_id):
        # The version decision needs the current journal plus all Kafka
        # coordinates and unmodified input. Project only these three fields
        # and collect only a bounded micro-batch, never the historical state.
        records = batch.collect()
        for start in range(0, len(records), limit):
            submit([(r.partition, r.offset, bytes(r.value))
                    for r in records[start:start+limit]])

    try:
        submit.set_processor(process)
        kafka = (spark.readStream.format("kafka")
                 .option("kafka.bootstrap.servers", "kafka:9092")
                 .option("subscribe", topic)
                 .option("startingOffsets", "earliest")
                 .option("failOnDataLoss", "true")
                 .option("maxOffsetsPerTrigger", str(partitions*limit))
                 .load().select("partition", "offset", "value"))
        # The checkpoint confirms admission to the durable inbox, not the
        # eventual Silver/Gold commit. An interrupted batch may replay.
        query = (kafka.writeStream.foreachBatch(apply)
                 .option("checkpointLocation", Path(checkpoint).resolve().as_uri())
                 .trigger(processingTime=f"{round(1000*float(config['trigger']))} milliseconds")
                 .start())
        ready()
        query.awaitTermination()
    finally:
        spark.stop()
