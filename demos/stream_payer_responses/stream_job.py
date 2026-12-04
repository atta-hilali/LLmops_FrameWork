"""Spark Structured Streaming demo: payer responses -> contract check -> bronze / DLQ -> live stats.

Two streaming queries run side by side:

1. ingest: reads new message files from ``inbox/``, validates each one against
   ``contracts/schemas/response.schema.json``, appends valid ones to ``bronze/`` (raw payload +
   source file + ingest time) and invalid ones to ``dlq/`` with the validation error.
   Nothing is dropped silently.
2. stats: reads ``bronze/`` as a stream, explodes the service lines, and prints a running
   count and paid amount per line status and CARC.

Stand-ins until A's stack exists: a folder replaces the Kafka topic, Parquet replaces Delta.
"""

from __future__ import annotations

import json
import os
import sys
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from settings import load_settings

LINE = T.StructType(
    [
        T.StructField("line_id", T.StringType()),
        T.StructField("status", T.StringType()),
        T.StructField("paid", T.DoubleType()),
        T.StructField("group_code", T.StringType()),
        T.StructField("carc", T.StringType()),
        T.StructField("rarc", T.StringType()),
        T.StructField("message", T.StringType()),
    ]
)
RESPONSE = T.StructType(
    [
        T.StructField("schema_version", T.StringType()),
        T.StructField("response_id", T.StringType()),
        T.StructField("claim_id", T.StringType()),
        T.StructField("event_time", T.TimestampType()),
        T.StructField("claim_status", T.StringType()),
        T.StructField("lines", T.ArrayType(LINE)),
    ]
)
BRONZE = T.StructType(
    [
        T.StructField("payload", T.StringType()),
        T.StructField("source_file", T.StringType()),
        T.StructField("ingest_time", T.TimestampType()),
    ]
)


def make_validator_udf(schema: dict[str, Any]) -> Any:  # noqa: ANN401 - pyspark UDF object
    """Return a UDF giving the first contract violation of a payload, or null if it is valid."""
    cache: dict[str, Any] = {}

    def first_error(payload: str) -> str | None:
        if "v" not in cache:  # built once per Python worker
            from jsonschema import Draft202012Validator, FormatChecker

            cache["v"] = Draft202012Validator(schema, format_checker=FormatChecker())
        try:
            message = json.loads(payload)
        except json.JSONDecodeError as exc:
            return f"not JSON: {exc.msg}"
        error = next(iter(cache["v"].iter_errors(message)), None)
        if error is None:
            return None
        where = "/".join(str(p) for p in error.absolute_path) or "(root)"
        return f"{where}: {error.message}"

    return F.udf(first_error, T.StringType())


def start_ingest(spark: SparkSession, s: dict[str, Any]) -> Any:  # noqa: ANN401
    """Start query 1: inbox files -> contract check -> bronze (valid) / dlq (invalid)."""
    validate = make_validator_udf(json.loads(s["contract"].read_text()))
    work = s["workdir"]

    raw = (
        spark.readStream.option("maxFilesPerTrigger", s["max_files_per_trigger"])
        .text(str(work / "inbox"))
        .select(
            F.col("value").alias("payload"),
            F.col("_metadata.file_name").alias("source_file"),
            F.current_timestamp().alias("ingest_time"),
        )
    )

    def route(batch: DataFrame, batch_id: int) -> None:
        checked = batch.withColumn("error", validate("payload")).cache()
        good = checked.filter(F.col("error").isNull()).drop("error")
        bad = checked.filter(F.col("error").isNotNull())
        good.write.mode("append").parquet(str(work / "bronze"))
        bad.write.mode("append").parquet(str(work / "dlq"))
        n_good, n_bad = good.count(), bad.count()
        print(f"[ingest] batch {batch_id}: {n_good} -> bronze, {n_bad} -> dlq", flush=True)
        for row in bad.select("source_file", "error").collect():
            print(f"[ingest]   DLQ {row.source_file}: {row.error}", flush=True)
        checked.unpersist()

    return (
        raw.writeStream.foreachBatch(route)
        .option("checkpointLocation", str(work / "checkpoints" / "ingest"))
        .trigger(processingTime=f"{s['trigger_seconds']} seconds")
        .queryName("ingest")
        .start()
    )


def start_stats(spark: SparkSession, s: dict[str, Any]) -> Any:  # noqa: ANN401
    """Start query 2: bronze stream -> per-line running stats printed to the console."""
    work = s["workdir"]
    lines = (
        spark.readStream.schema(BRONZE)
        .parquet(str(work / "bronze"))
        .select(F.from_json("payload", RESPONSE).alias("r"))
        .select(F.explode("r.lines").alias("line"))
    )
    stats = (
        lines.groupBy(
            F.col("line.status").alias("status"),
            F.concat_ws("-", "line.group_code", "line.carc").alias("code"),
        )
        .agg(F.count("*").alias("lines"), F.round(F.sum("line.paid"), 2).alias("paid_total"))
        .orderBy("status", "code")
    )
    return (
        stats.writeStream.outputMode("complete")
        .format("console")
        .option("truncate", False)
        .option("checkpointLocation", str(work / "checkpoints" / "stats"))
        .trigger(processingTime=f"{s['trigger_seconds']} seconds")
        .queryName("stats")
        .start()
    )


def main() -> None:
    """Create the folders, start both queries and run until interrupted (Ctrl+C)."""
    s = load_settings()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # workers use the driver's Python
    for sub in ("inbox", "bronze", "dlq", "checkpoints"):
        (s["workdir"] / sub).mkdir(parents=True, exist_ok=True)
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("denial-shield-demo-payer-responses")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    start_ingest(spark, s)
    start_stats(spark, s)
    print(f"[demo] streaming from {s['workdir'] / 'inbox'}; Ctrl+C to stop", flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
