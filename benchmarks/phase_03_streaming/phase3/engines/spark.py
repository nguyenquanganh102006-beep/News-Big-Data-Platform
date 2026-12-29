"""Spark Structured Streaming reads Kafka. Only bounded, prepared data reach A2."""
import os
from pathlib import Path
import sys


def _prepare(payload):
    from phase3.pipeline import prepare

    return prepare(bytes(payload))


def run(topic, group, checkpoint, tuning, handle, ready):
    from pyspark.sql import SparkSession, functions as sf

    os.environ["PYSPARK_PYTHON"] = sys.executable
    jars = ",".join(str(path) for path in sorted(Path("/opt/spark-kafka").glob("*.jar")))
    spark = (SparkSession.builder.master("local[2]").appName(group)
             .config("spark.jars", jars)
             .config("spark.executorEnv.POLARS_MAX_THREADS", "1")
             .config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.shuffle.partitions", "2")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    def apply(batch, batch_id):
        # One input partition. A Python scalar UDF executes on the executor
        # and preserves Kafka ordering. Only the durable writer runs here.
        previous = None
        count = 0
        for row in batch.toLocalIterator():
            if previous is not None and row.offset != previous + 1:
                raise RuntimeError("unexpected Kafka order")
            handle(row.offset, bytes(row.prepared))
            previous = row.offset
            count += 1
        if count:
            print("Spark batch", batch_id, "records", count, "last durable offset", previous)

    try:
        kafka = (spark.readStream.format("kafka")
                 .option("kafka.bootstrap.servers", "kafka:9092")
                 .option("subscribe", topic)
                 .option("startingOffsets", "earliest")
                 .option("failOnDataLoss", "true")
                 .option("maxOffsetsPerTrigger", "64").load())
        data = kafka.select("offset", sf.udf(_prepare, "binary")("value").alias("prepared"))
        # Structured Streaming uses its checkpoint commits, not Kafka group
        # commits. A partial foreachBatch must replay into the idempotent sink.
        query = (data.writeStream.foreachBatch(apply)
                 .option("checkpointLocation", Path(checkpoint).as_uri())
                 .trigger(processingTime=f"{round(1000 * float(tuning))} milliseconds")
                 .start())
        ready()
        query.awaitTermination()
    finally:
        spark.stop()
