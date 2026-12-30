"""Structured Streaming reads Kafka and exports sanitized query telemetry."""

import json
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from debezium import TOPICS
from spark.sink import warehouse, write

STATE = Path("/state/status.json")


def publish(**info):
    if info.get("error"):
        history = STATE.with_name("errors.json")
        records = json.loads(history.read_text()) if history.exists() else []
        records.append({"timestamp": time.time(), "error": info["error"]})
        scratch = history.with_suffix(".tmp")
        scratch.write_text(json.dumps(records[-10:]))
        scratch.replace(history)
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(dict(info, heartbeat=time.time())))
    tmp.replace(STATE)


def consume(frame, batch):
    rows = frame.collect()  # maxOffsetsPerTrigger bounds driver memory
    with warehouse() as db:
        invalid = write(db, rows, batch)
    print(f"Committed batch={batch} input={len(rows)} rejected={invalid}", flush=True)


def main():
    spark = (
        SparkSession.builder.appName("HRM warehouse")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", ",".join(TOPICS))
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 10000)
        .option("failOnDataLoss", "true")
        .load()
    )
    schema = "op STRING, after MAP<STRING,STRING>, source STRUCT<table:STRING>"
    parsed = raw.select(
        "topic",
        "partition",
        "offset",
        F.col("value").isNull().alias("tombstone"),
        F.from_json(F.col("key").cast("string"), "MAP<STRING,STRING>").alias("key"),
        F.from_json(F.col("value").cast("string"), schema).alias("cdc"),
    )
    events = parsed.selectExpr(
        "topic",
        "partition",
        "offset",
        "tombstone",
        "key",
        "cdc.op",
        "cdc.after",
        "cdc.source.table AS origin",
    )
    query = (
        events.writeStream.queryName("hrm")
        .foreachBatch(consume)
        .option("checkpointLocation", "/state/checkpoints")
        .trigger(processingTime="5 seconds")
        .start()
    )
    latest = {}
    while not query.awaitTermination(2):
        progress = query.lastProgress
        if progress and (progress["numInputRows"] or not latest):
            latest = {
                k: progress.get(k)
                for k in (
                    "batchId",
                    "timestamp",
                    "numInputRows",
                    "inputRowsPerSecond",
                    "processedRowsPerSecond",
                    "durationMs",
                )
            }
        publish(active=query.isActive, status=query.status, progress=latest)


if __name__ == "__main__":
    try:
        main()
        publish(active=False, error="Query stopped")
    except Exception as exc:
        reason = next(
            (
                code
                for code in (
                    "OperationalError",
                    "IntegrityError",
                    "KafkaException",
                    "AnalysisException",
                    "DataLossException",
                )
                if code in str(exc)
            ),
            type(exc).__name__,
        )
        publish(active=False, error=reason)
        raise
