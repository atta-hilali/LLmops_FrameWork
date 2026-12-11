"""SS6 logic: quality and cost metrics per simulated day, payer and model version.

A window is one simulated day of predictions (by the claim's event time). Its
metrics change while answers arrive, so SS6 computes the whole window again each
time one of its rows changes.
"""

from __future__ import annotations

from collections.abc import Iterable

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from contracts import tables

COLUMNS = list(tables()["gold.metrics_windowed"]["columns"])
NO_VERSION = "none"
ALL_PAYERS = "ALL"


def changed_windows(changes: DataFrame) -> DataFrame:
    """Return the start of every window touched by a change-feed batch."""
    return (
        changes.where(F.col("_change_type").isin("insert", "update_postimage"))
        .where(F.col("prediction_event_time").isNotNull())
        .select(F.date_trunc("day", "prediction_event_time").alias("window_start"))
        .distinct()
    )


def _share(numerator: Column, denominator: Column) -> Column:
    return F.when(denominator > 0, numerator / denominator)


def window_metrics(
    labeled: DataFrame, predictions: DataFrame, positive_levels: Iterable[str]
) -> DataFrame:
    """Compute one row per window, payer (and ALL) and model version.

    ``labeled`` is gold.labeled_predictions; ``predictions`` is silver.predictions,
    for the latency of each prediction.
    """
    latency = predictions.groupBy("prediction_id").agg(
        F.max(F.col("risk_latency_ms") + F.coalesce(F.col("llm_latency_ms"), F.lit(0))).alias(
            "latency_ms"
        )
    )
    rows = (
        labeled.where(F.col("prediction_event_time").isNotNull())
        .join(latency, "prediction_id", "left")
        .withColumn("window_start", F.date_trunc("day", "prediction_event_time"))
        .withColumn("risk_model_version", F.coalesce("risk_model_version", F.lit(NO_VERSION)))
        .withColumn("is_labeled", F.col("outcome").isin("denied", "paid"))
        .withColumn("actual", F.col("outcome") == "denied")
        .withColumn("flagged", F.col("risk_level").isin(*positive_levels))
    )
    both = rows.unionByName(rows.withColumn("payer_id", F.lit(ALL_PAYERS)))

    def count(condition: Column) -> Column:
        return F.sum(F.when(condition, 1).otherwise(0))

    labeled_flag = F.col("is_labeled")
    grouped = both.groupBy("window_start", "payer_id", "risk_model_version").agg(
        count(labeled_flag).alias("labeled_count"),
        count(labeled_flag & F.col("flagged") & F.col("actual")).alias("tp"),
        count(labeled_flag & F.col("flagged") & ~F.col("actual")).alias("fp"),
        count(labeled_flag & ~F.col("flagged") & F.col("actual")).alias("fn"),
        count(labeled_flag & ~F.col("flagged") & ~F.col("actual")).alias("tn"),
        F.avg(F.coalesce(F.col("abstained"), F.lit(False)).cast("double")).alias("abstention_rate"),
        F.avg(F.col("flagged").cast("double")).alias("llm_share"),
        F.percentile_approx("latency_ms", 0.95).cast("double").alias("p95_latency_ms"),
    )
    precision = _share(F.col("tp"), F.col("tp") + F.col("fp"))
    recall = _share(F.col("tp"), F.col("tp") + F.col("fn"))
    return (
        grouped.withColumn("precision", precision.cast("double"))
        .withColumn("recall", recall.cast("double"))
        .withColumn(
            "f1",
            _share(
                2 * F.col("precision") * F.col("recall"), F.col("precision") + F.col("recall")
            ).cast("double"),
        )
        .withColumn(
            "false_alarm_rate", _share(F.col("fp"), F.col("fp") + F.col("tn")).cast("double")
        )
        .withColumn("window_end", F.col("window_start") + F.expr("INTERVAL 1 DAY"))
        .withColumn("labeled_count", F.col("labeled_count").cast("bigint"))
        .select(*COLUMNS)
    )


def merge_metrics_sql(target: str, source: str) -> str:
    """Return the MERGE that replaces the metrics of the windows in ``source``."""
    keys = tables()["gold.metrics_windowed"]["key"]
    on = " AND ".join(f"t.{key} = s.{key}" for key in keys)
    return (
        f"MERGE INTO {target} t USING {source} s ON {on} "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )


def postgres_upsert_sql() -> str:
    """Return the statement that copies one row to Postgres (a retry changes nothing)."""
    keys = tables()["gold.metrics_windowed"]["key"]
    names = ", ".join(COLUMNS)
    values = ", ".join(["%s"] * len(COLUMNS))
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in COLUMNS if c not in keys)
    return (
        f"INSERT INTO metrics_windowed ({names}) VALUES ({values}) "
        f"ON CONFLICT ({', '.join(keys)}) DO UPDATE SET {updates}"
    )
