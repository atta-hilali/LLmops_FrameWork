"""SS2 reading and writing. The logic is in transforms.py.

New claims in silver.claims start a micro-batch. Each batch computes every feature
for the current window and MERGEs them into gold.features_current, so running a
batch twice gives the same table.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from streaming.common.runtime import start_query
from streaming.common.tables import table_uri
from streaming.ss2_features import transforms

TABLES = ["silver.claims", "silver.service_lines", "silver.responses", "gold.features_current"]


def read(spark: SparkSession, name: str) -> DataFrame:
    """Read a Delta table as a batch."""
    return spark.read.format("delta").load(table_uri(name))


def update_features(spark: SparkSession, history_days: int) -> int:
    """Compute every feature for the current window and save it. Return the rows saved."""
    claims = read(spark, "silver.claims")
    now = claims.agg(F.max("event_time").cast("long").alias("now")).first()
    if now is None or now["now"] is None:
        return 0
    since = F.timestamp_seconds(F.lit(int(now["now"]) - history_days * 86400))
    recent_claims = claims.where(F.col("event_time") >= since)
    lines = read(spark, "silver.service_lines").where(F.col("event_time") >= since)
    responses = read(spark, "silver.responses").where(F.col("event_time") >= since)

    events = transforms.feature_events(recent_claims, lines, responses)
    rows = transforms.feature_rows(transforms.values_at(events, int(now["now"]))).persist()
    try:
        rows.createOrReplaceTempView("new_features")
        target = f"delta.`{table_uri('gold.features_current')}`"
        spark.sql(transforms.merge_features_sql(target, "new_features"))
        return rows.count()
    finally:
        rows.unpersist()


def write_batch(config: dict[str, Any]) -> Callable[[DataFrame, int], None]:
    """Return the function that runs for each micro-batch of new claims."""

    def write(batch: DataFrame, _batch_id: int) -> None:
        if batch.isEmpty():
            return
        update_features(batch.sparkSession, int(config["history_days"]))

    return write


def start(spark: SparkSession, config: dict[str, Any]) -> list[StreamingQuery]:
    """Start the query."""
    new_claims = spark.readStream.format("delta").load(table_uri("silver.claims"))
    return [
        start_query(new_claims.select("claim_id"), "ss2", "features", write_batch(config), config)
    ]
