"""SS4 reading and writing. The logic is in transforms.py.

Two queries, because either side can come last: new predictions (silver.predictions)
and new answers (silver.responses). Both rebuild the rows of the claims they see
from the saved tables and MERGE them, so the order and a retry do not matter.

SS4 must run in the same Spark application as SS5 (``run.py ss4 ss5``): both write
gold.labeled_predictions, and only queries of one application can retry safely
after a conflict.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from streaming.common.runtime import start_query
from streaming.common.tables import retry_on_conflict, table_uri
from streaming.ss4_outcome_join import transforms

TABLES = ["silver.claims", "silver.predictions", "silver.responses", "gold.labeled_predictions"]


def read(spark: SparkSession, name: str) -> DataFrame:
    """Read a Delta table as a batch."""
    return spark.read.format("delta").load(table_uri(name))


def label_claims(spark: SparkSession, claim_ids: DataFrame, config: dict[str, Any]) -> None:
    """Rebuild and save the labeled rows of these claims."""
    ids = claim_ids.select("claim_id").distinct()
    predictions = read(spark, "silver.predictions").join(ids, "claim_id", "left_semi")
    responses = read(spark, "silver.responses").join(ids, "claim_id", "left_semi")
    rows = transforms.labeled_rows(predictions, responses, config["carc_categories"]).persist()
    try:
        rows.createOrReplaceTempView("ss4_labels")
        target = f"delta.`{table_uri('gold.labeled_predictions')}`"
        merge = transforms.label_predictions_sql(target, "ss4_labels")
        retry_on_conflict(lambda: spark.sql(merge))
    finally:
        rows.unpersist()


def mark_no_response(spark: SparkSession, config: dict[str, Any]) -> None:
    """Give ``no_response`` to predictions without an answer for too long."""
    now = read(spark, "silver.claims").agg(F.max("event_time").cast("long")).first()
    if now is None or now[0] is None:
        return
    cutoff = int(now[0]) - int(config["no_response_after_days"]) * 86400
    target = f"delta.`{table_uri('gold.labeled_predictions')}`"
    retry_on_conflict(lambda: spark.sql(transforms.no_response_sql(target, cutoff)))


def write_batch(config: dict[str, Any], check_waiting: bool) -> Callable[[DataFrame, int], None]:
    """Return the function that labels the claims of one micro-batch."""

    def write(batch: DataFrame, _batch_id: int) -> None:
        if batch.isEmpty():
            return
        label_claims(batch.sparkSession, batch, config)
        if check_waiting:
            mark_no_response(batch.sparkSession, config)

    return write


def start(spark: SparkSession, config: dict[str, Any]) -> list[StreamingQuery]:
    """Start both queries."""

    def new_rows(name: str) -> DataFrame:
        return spark.readStream.format("delta").load(table_uri(name)).select("claim_id")

    return [
        start_query(
            new_rows("silver.predictions"), "ss4", "predictions", write_batch(config, False), config
        ),
        start_query(
            new_rows("silver.responses"), "ss4", "responses", write_batch(config, True), config
        ),
    ]
