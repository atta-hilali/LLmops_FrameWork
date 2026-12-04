"""SS5 reading and writing. The logic is in transforms.py."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from contracts import topics
from streaming.common.kafka import read_topic, write_topic
from streaming.common.parsing import dead_letters, raw_messages
from streaming.common.runtime import start_query
from streaming.common.tables import retry_on_conflict, table_uri
from streaming.ss5_feedback import transforms

TABLES = ["silver.feedback", "gold.labeled_predictions"]


def save_feedback(checked: DataFrame) -> None:
    """Save decisions in silver, then update gold from silver.

    Both steps can run twice without changing the result. If the job stops
    between them, the retried batch finds the saved rows and updates gold.
    """
    spark = checked.sparkSession
    batch = transforms.silver_feedback(checked).persist()
    try:
        silver, gold = table_uri("silver.feedback"), table_uri("gold.labeled_predictions")
        batch.createOrReplaceTempView("new_feedback")
        spark.sql(transforms.insert_feedback_sql(f"delta.`{silver}`", "new_feedback"))

        saved = spark.read.format("delta").load(silver)
        transforms.latest_decisions(saved, batch).createOrReplaceTempView("latest_decisions")
        merge = transforms.label_predictions_sql(f"delta.`{gold}`", "latest_decisions")
        # SS4 also writes this table, from the same application.
        retry_on_conflict(lambda: spark.sql(merge))
    finally:
        batch.unpersist()


def write_batch(config: dict[str, Any]) -> Callable[[DataFrame, int], None]:
    """Return the function that writes one micro-batch."""
    dead_letter_topic = config["topic"] + topics()["dead_letter"]["suffix"]

    def write(batch: DataFrame, _batch_id: int) -> None:
        checked = transforms.check_feedback(batch).persist()
        try:
            save_feedback(checked)
            write_topic(dead_letters(checked), dead_letter_topic, config)
        finally:
            checked.unpersist()

    return write


def start(spark: SparkSession, config: dict[str, Any]) -> list[StreamingQuery]:
    """Start the query."""
    messages = raw_messages(read_topic(spark, config["topic"], config))
    return [start_query(messages, "ss5", "feedback", write_batch(config), config)]
