"""Bounded Spark Structured Streaming micro-batches with executor-side features."""
import os
from pathlib import Path
import sys


def _blocks(iterator, limit):
    from phase3.v2.features import prepare

    records = []
    for row in iterator:
        records.append(prepare(bytes(row.value)))
        if len(records) == limit:
            yield os.getpid(), row.partition, records
            records = []
    if records:
        yield os.getpid(), row.partition, records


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
             .config("spark.sql.shuffle.partitions", partitions)
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    def apply(batch, batch_id):
        # collect only the bounded micro-batch of executor-prepared blocks.
        # toLocalIterator would schedule partitions serially. No unbounded
        # stream or historical state is collected on the Spark driver.
        blocks = batch.rdd.mapPartitions(lambda rows: _blocks(rows, limit)).collect()
        if not blocks:
            return
        for _, _, block in blocks:
            submit(block)
        print("Spark batch", batch_id, "workers", len({p for p,_,_ in blocks}),
              "partitions", len({k for _,k,_ in blocks}),
              "records", sum(len(block) for _,_,block in blocks))

    try:
        kafka = (spark.readStream.format("kafka")
                 .option("kafka.bootstrap.servers", "kafka:9092")
                 .option("subscribe", topic)
                 .option("startingOffsets", "earliest")
                 .option("failOnDataLoss", "true")
                 .option("maxOffsetsPerTrigger", str(partitions*limit))
                 .load().select("partition", "value"))
        # Offsets commit to Spark's checkpoint only after all submits return.
        # A failure mid-batch can replay previously acknowledged inbox items.
        query = (kafka.writeStream.foreachBatch(apply)
                 .option("checkpointLocation", Path(checkpoint).resolve().as_uri())
                 .trigger(processingTime=f"{round(1000*float(config['trigger']))} milliseconds")
                 .start())
        ready()
        query.awaitTermination()
    finally:
        spark.stop()
