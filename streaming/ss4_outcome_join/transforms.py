"""SS4 logic: join each prediction with the payer's answer.

``outcome`` is ``denied`` when at least one line is DENIED, ``paid`` when none is
(a REDUCED line is paid), and ``no_response`` when no answer came within
``no_response_after_days`` simulated days.
"""

from __future__ import annotations

from collections.abc import Mapping

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# The gold.labeled_predictions columns SS4 owns. The feedback_* columns are SS5's.
PREDICTION_COLUMNS = {
    "claim_id": "claim_id",
    "payer_id": "payer_id",
    "provider_id": "provider_id",
    "prediction_event_time": "prediction_event_time",
    "risk_score": "risk_score",
    "risk_level": "risk_level",
    "predicted_category": "predicted_category",
    "abstained": "abstained",
    "served_by": "served_by",
    "risk_model_version": "risk_model_version",
    "llm_version": "llm_version",
    "prompt_version": "prompt_version",
    "features_version": "features_version",
}
OUTCOME_COLUMNS = (
    "outcome",
    "outcome_category",
    "outcome_carc",
    "response_event_time",
    "labeled_at",
)


def latest_predictions(predictions: DataFrame) -> DataFrame:
    """Keep one row per prediction_id (Kafka may deliver a claim twice)."""
    return (
        predictions.groupBy("prediction_id")
        .agg(F.max_by(F.struct(*predictions.columns), "scored_at").alias("p"))
        .select("p.*")
    )


def prediction_rows(predictions: DataFrame) -> DataFrame:
    """Return the prediction columns of gold.labeled_predictions."""
    first_category = F.when(F.size("issues") > 0, F.col("issues")[0]["category"])
    return latest_predictions(predictions).select(
        "prediction_id",
        "claim_id",
        "payer_id",
        "provider_id",
        F.col("event_time").alias("prediction_event_time"),
        "risk_score",
        "risk_level",
        first_category.alias("predicted_category"),
        "abstained",
        "served_by",
        "risk_model_version",
        "llm_version",
        "prompt_version",
        "features_version",
    )


def category_of(carc: Column, categories: Mapping[str, str]) -> Column:
    """Return the denial category of a CARC, or ``unknown``."""
    mapping = F.create_map(*[F.lit(x) for pair in categories.items() for x in pair])
    return F.coalesce(mapping[carc], F.lit("unknown"))


def claim_outcomes(responses: DataFrame, categories: Mapping[str, str]) -> DataFrame:
    """Return one outcome per claim from silver.responses (one row per answered line).

    A resent answer has the same lines: the first answer of each line is used.
    """
    lines = (
        responses.groupBy("claim_id", "line_id")
        .agg(F.min_by(F.struct("line_status", "carc", "event_time"), "event_time").alias("r"))
        .select("claim_id", "line_id", "r.*")
    )
    denied = F.col("line_status") == "DENIED"
    # min() skips nulls, so this is the CARC of the first denied line.
    first_denial = F.min(F.when(denied, F.struct("line_id", "carc")))["carc"]
    outcomes = lines.groupBy("claim_id").agg(
        F.max(denied.cast("int")).alias("any_denied"),
        first_denial.alias("denied_carc"),
        F.min("event_time").alias("response_event_time"),
    )
    is_denied = F.col("any_denied") == 1
    return outcomes.select(
        "claim_id",
        F.when(is_denied, F.lit("denied")).otherwise(F.lit("paid")).alias("outcome"),
        F.when(is_denied, category_of(F.col("denied_carc"), categories)).alias("outcome_category"),
        F.when(is_denied, F.col("denied_carc")).alias("outcome_carc"),
        "response_event_time",
    )


def labeled_rows(
    predictions: DataFrame, responses: DataFrame, categories: Mapping[str, str]
) -> DataFrame:
    """Join predictions with their outcome. The outcome is null until the answer comes."""
    return (
        prediction_rows(predictions)
        .join(claim_outcomes(responses, categories), "claim_id", "left")
        .withColumn("labeled_at", F.when(F.col("outcome").isNotNull(), F.current_timestamp()))
    )


def label_predictions_sql(target: str, source: str) -> str:
    """Return the MERGE that saves SS4's columns, without touching the feedback_* ones.

    A known outcome is never replaced by null: the row of a prediction that comes
    again before its answer keeps the outcome it has. A late answer replaces
    ``no_response``.
    """
    updates = [f"t.{name} = s.{value}" for name, value in PREDICTION_COLUMNS.items()]
    updates += [
        f"t.{name} = CASE WHEN s.outcome IS NOT NULL THEN s.{name} ELSE t.{name} END"
        for name in OUTCOME_COLUMNS
    ]
    inserted = ["prediction_id", *PREDICTION_COLUMNS, *OUTCOME_COLUMNS]
    return (
        f"MERGE INTO {target} t USING {source} s ON t.prediction_id = s.prediction_id "
        f"WHEN MATCHED THEN UPDATE SET {', '.join(updates)} "
        f"WHEN NOT MATCHED THEN INSERT ({', '.join(inserted)}) "
        f"VALUES ({', '.join(f's.{name}' for name in inserted)})"
    )


def no_response_sql(target: str, cutoff_epoch: int) -> str:
    """Return the UPDATE that gives ``no_response`` to predictions waiting too long."""
    return (
        f"UPDATE {target} SET outcome = 'no_response', labeled_at = current_timestamp() "
        "WHERE outcome IS NULL AND prediction_event_time IS NOT NULL "
        f"AND prediction_event_time < timestamp_seconds({int(cutoff_epoch)})"
    )
