"""SS5 logic: parse and check reviewer decisions, then choose the latest one."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from contracts import categories
from streaming.common.parsing import (
    good_messages,
    is_bad_time,
    is_blank,
    to_timestamp,
    with_message,
    with_reasons,
)

_FIELDS = (
    "schema_version",
    "feedback_id",
    "prediction_id",
    "claim_id",
    "event_time",
    "reviewer_id",
    "decision",
    "corrected_category",
    "corrected_reason",
    "comment",
)
FEEDBACK_SCHEMA = StructType([StructField(name, StringType()) for name in _FIELDS])


def check_feedback(raw: DataFrame) -> DataFrame:
    """Parse decisions and add the reasons to refuse them."""
    msg = F.col("msg")
    category = msg["corrected_category"]
    checks = {
        f"missing_{name}": is_blank(msg[name])
        for name in ("feedback_id", "prediction_id", "claim_id", "reviewer_id")
    }
    checks |= {
        "invalid_event_time": is_bad_time(msg["event_time"]),
        "invalid_decision": ~msg["decision"].isin("accepted", "edited", "rejected"),
        "invalid_corrected_category": category.isNotNull() & ~category.isin(*categories()),
    }
    return with_reasons(with_message(raw, FEEDBACK_SCHEMA), checks)


def silver_feedback(checked: DataFrame) -> DataFrame:
    """Build the silver.feedback rows.

    Clicking twice sends the same feedback_id twice. The first message is kept,
    and the Kafka position decides which one that is, so a retry keeps the same.
    """
    msg = F.col("msg")
    first = Window.partitionBy(msg["feedback_id"]).orderBy(
        "kafka_timestamp", "partition", "offset"
    )
    return (
        good_messages(checked)
        .withColumn("position", F.row_number().over(first))
        .where("position = 1")
        .select(
            *[msg[name].alias(name) for name in ("feedback_id", "prediction_id", "claim_id")],
            to_timestamp(msg["event_time"]).alias("event_time"),
            *[
                msg[name].alias(name)
                for name in (
                    "reviewer_id",
                    "decision",
                    "corrected_category",
                    "corrected_reason",
                    "comment",
                )
            ],
            "kafka_timestamp",
            "ingest_time",
        )
    )


def latest_decisions(feedback: DataFrame, changed: DataFrame) -> DataFrame:
    """Return the latest decision for each prediction in ``changed``.

    It looks at all saved feedback, so the order in which messages arrive does
    not matter. If two decisions have the same time, the feedback ID decides.
    """
    latest = Window.partitionBy("prediction_id").orderBy(
        F.col("event_time").desc(), F.col("feedback_id").desc()
    )
    return (
        feedback.join(changed.select("prediction_id").distinct(), "prediction_id", "left_semi")
        .withColumn("position", F.row_number().over(latest))
        .where("position = 1")
        .drop("position")
    )


def insert_feedback_sql(target: str, source: str) -> str:
    """Return the MERGE that adds only new feedback to silver.feedback."""
    return (
        f"MERGE INTO {target} t USING {source} s ON t.feedback_id = s.feedback_id "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def label_predictions_sql(target: str, source: str) -> str:
    """Return the MERGE that updates gold.labeled_predictions.

    It only changes the feedback_* columns: the others belong to SS4. Feedback
    often arrives before the payer's answer, so a missing row is created and SS4
    completes it later. An older decision never replaces a newer one.
    """
    columns = {
        "feedback_id": "feedback_id",
        "feedback_event_time": "event_time",
        "feedback_reviewer_id": "reviewer_id",
        "feedback_decision": "decision",
        "feedback_category": "corrected_category",
        "feedback_reason": "corrected_reason",
        "feedback_comment": "comment",
    }
    updates = ", ".join(f"t.{name} = s.{value}" for name, value in columns.items())
    inserted = {"prediction_id": "prediction_id", "claim_id": "claim_id", **columns}
    names = ", ".join(inserted)
    values = ", ".join(f"s.{value}" for value in inserted.values())
    return (
        f"MERGE INTO {target} t USING {source} s ON t.prediction_id = s.prediction_id "
        "WHEN MATCHED AND (t.feedback_event_time IS NULL "
        "OR s.event_time > t.feedback_event_time "
        "OR (s.event_time = t.feedback_event_time AND s.feedback_id > t.feedback_id)) "
        f"THEN UPDATE SET {updates} "
        f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})"
    )
