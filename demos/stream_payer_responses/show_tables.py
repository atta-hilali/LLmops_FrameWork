"""Read back what the stream job stored: bronze rows and dead-letter rows (batch read)."""

from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from settings import load_settings


def main() -> None:
    """Print counts and a few rows of ``bronze/`` and every row of ``dlq/``."""
    s = load_settings()
    empty = [
        name
        for name in ("bronze", "dlq")
        if not any((s["workdir"] / name).glob("*.parquet"))
    ]
    if empty:
        print(
            f"Nothing stored yet in: {', '.join(empty)}.\n"
            "Run in order: stream_job.py (terminal 1), then producer.py (terminal 2),\n"
            "wait for the last '[ingest] batch' line, Ctrl+C the job, then run show_tables.py."
        )
        sys.exit(1)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = SparkSession.builder.master("local[1]").appName("demo-show").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    bronze = spark.read.parquet(str(s["workdir"] / "bronze"))
    dlq = spark.read.parquet(str(s["workdir"] / "dlq"))
    print(f"bronze: {bronze.count()} rows   dlq: {dlq.count()} rows")
    bronze.select(
        "source_file",
        "ingest_time",
        F.get_json_object("payload", "$.claim_id").alias("claim_id"),
        F.get_json_object("payload", "$.claim_status").alias("claim_status"),
    ).orderBy("source_file").show(5, truncate=False)
    dlq.select("source_file", "error").orderBy("source_file").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
