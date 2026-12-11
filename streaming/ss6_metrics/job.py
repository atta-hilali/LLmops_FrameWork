"""SS6 reading and writing. The logic is in transforms.py.

gold.labeled_predictions is updated in place, so SS6 reads its change feed. Each
micro-batch finds the windows that changed, computes them again from the table and
MERGEs them into gold.metrics_windowed, then copies them to Postgres for Grafana.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from streaming.common.runtime import start_query
from streaming.common.tables import table_uri
from streaming.ss6_metrics import transforms

log = logging.getLogger(__name__)

TABLES = ["gold.labeled_predictions", "silver.predictions", "gold.metrics_windowed"]


def read(spark: SparkSession, name: str) -> DataFrame:
    """Read a Delta table as a batch."""
    return spark.read.format("delta").load(table_uri(name))


def copy_to_postgres(rows: list[Any], settings: dict[str, Any]) -> None:
    """Insert or update the rows in Postgres. Does nothing without a host."""
    if not settings.get("host") or not rows:
        return
    import psycopg

    with (
        psycopg.connect(
            host=settings["host"],
            port=int(settings["port"]),
            dbname=settings["dbname"],
            user=settings["user"],
            password=settings["password"],
            connect_timeout=10,
        ) as connection,
        connection.cursor() as cursor,
    ):
        cursor.executemany(
            transforms.postgres_upsert_sql(),
            [tuple(row[c] for c in transforms.COLUMNS) for row in rows],
        )


def update_windows(spark: SparkSession, windows: DataFrame, config: dict[str, Any]) -> int:
    """Compute the changed windows again and save them. Return the rows saved."""
    labeled = read(spark, "gold.labeled_predictions").withColumn(
        "window_start", F.date_trunc("day", "prediction_event_time")
    )
    labeled = labeled.join(F.broadcast(windows), "window_start", "left_semi").drop("window_start")
    predictions = read(spark, "silver.predictions").join(
        labeled.select("prediction_id"), "prediction_id", "left_semi"
    )
    metrics = transforms.window_metrics(labeled, predictions, config["positive_levels"]).persist()
    try:
        metrics.createOrReplaceTempView("ss6_metrics")
        target = f"delta.`{table_uri('gold.metrics_windowed')}`"
        spark.sql(transforms.merge_metrics_sql(target, "ss6_metrics"))
        rows = metrics.collect()
        try:
            copy_to_postgres(rows, config["postgres"])
        except Exception:
            # Delta is the reference: the next change copies the windows again.
            log.exception("could not copy the metrics to Postgres")
        return len(rows)
    finally:
        metrics.unpersist()


def write_batch(config: dict[str, Any]) -> Callable[[DataFrame, int], None]:
    """Return the function that runs for each batch of changes."""

    def write(changes: DataFrame, _batch_id: int) -> None:
        windows = transforms.changed_windows(changes).persist()
        try:
            if not windows.isEmpty():
                update_windows(changes.sparkSession, windows, config)
        finally:
            windows.unpersist()

    return write


def start(spark: SparkSession, config: dict[str, Any]) -> list[StreamingQuery]:
    """Start the query on the change feed of gold.labeled_predictions."""
    changes = (
        spark.readStream.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", 0)
        .load(table_uri("gold.labeled_predictions"))
        .select("prediction_event_time", "_change_type")
    )
    return [start_query(changes, "ss6", "metrics", write_batch(config), config)]
